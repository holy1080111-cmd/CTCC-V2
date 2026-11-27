"""Publish a new private profile for the owned Linux Paper container."""

from __future__ import annotations

import os
import re
import ssl
import stat
import sys
from dataclasses import asdict, dataclass
from pathlib import Path

from app.api.paper58_owned_http_v1 import _TOKEN
from app.core.owned_paper58_runtime_v1 import Paper58DatabaseBinding, _routes
from app.domain.source_primitives import canonical
from scripts.run_paper58_container_v1 import (
    _CA,
    _PROFILE,
    _PROFILE_MEMBERS,
    _SCHEME,
    _SECRET_NAMES,
    _file_state,
    _identity,
    _read_regular,
    _secret_text,
    _sha,
    _valid_digest,
)

_LOCK = ".paper-profile.provisioning"
_PENDING = ".paper-profile.pending"
_CA_LIMIT = 64 * 1024
_FILE_LIMIT = 4096
_CA_PEM = re.compile(
    rb"-----BEGIN CERTIFICATE-----\r?\n(?:[A-Za-z0-9+/=]+\r?\n)+"
    rb"-----END CERTIFICATE-----(?:\r?\n)?\Z"
)


class Paper58ContainerProfileRefused(ValueError):
    """Private inputs and storage failures are represented by fixed codes."""


def _require(condition) -> None:
    if not condition:
        raise ValueError("paper58_container_profile_admission_failed") from None


@dataclass(frozen=True, slots=True, repr=False)
class Paper58ContainerProfile:
    source_manifest_sha256: str
    port: int
    ca_pem: bytes
    database_binding: Paper58DatabaseBinding
    api_token: str
    owner_database_url: str
    actor_database_url: str


def _contents(profile: Paper58ContainerProfile) -> dict[str, bytes]:
    _require(type(profile) is Paper58ContainerProfile)
    _require(
        _valid_digest(profile.source_manifest_sha256)
        and type(profile.port) is int
        and 1024 <= profile.port <= 65535
        and type(profile.database_binding) is Paper58DatabaseBinding
        and type(profile.api_token) is str
        and _TOKEN.fullmatch(profile.api_token) is not None
    )
    binding = asdict(profile.database_binding)
    Paper58DatabaseBinding(**binding)
    values = (profile.api_token, profile.owner_database_url, profile.actor_database_url)
    _require(
        all(type(value) is str and 0 < len(value) <= _FILE_LIMIT for value in values)
    )
    secrets = {
        name: value.encode("utf-8")
        for name, value in zip(_SECRET_NAMES, values, strict=True)
    }
    _require(
        all(len(payload) <= _FILE_LIMIT for payload in secrets.values())
        and all(
            _secret_text(payload) == value
            for payload, value in zip(secrets.values(), values, strict=True)
        )
    )
    owner, actor = _routes(profile.owner_database_url, profile.actor_database_url)
    _require(
        owner.port is not None
        and owner.password
        and actor.password
        and owner.password != actor.password
    )
    ca = profile.ca_pem
    _require(type(ca) is bytes and 0 < len(ca) <= _CA_LIMIT and _CA_PEM.fullmatch(ca))
    trust = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    before = trust.cert_store_stats()
    trust.load_verify_locations(cadata=ca.decode("ascii"))
    stats = trust.cert_store_stats()
    _require(all(stats[key] == before[key] + 1 for key in ("x509", "x509_ca")))
    document = {
        "schema": _SCHEME,
        "source_manifest_sha256": profile.source_manifest_sha256,
        "port": profile.port,
        "secret_files_sha256": {name: _sha(raw) for name, raw in secrets.items()},
        "ca_sha256": _sha(ca),
        "database_binding": binding,
    }
    return {**secrets, _CA: ca, _PROFILE: canonical(document) + b"\n"}


def build_paper58_container_profile_v1(
    *,
    source_manifest_sha256: str,
    port: int,
    ca_pem: bytes,
    database_binding: Paper58DatabaseBinding,
    api_token: str,
    owner_database_url: str,
    actor_database_url: str,
) -> Paper58ContainerProfile:
    """Validate supplied private data in memory without connecting to PostgreSQL."""
    try:
        profile = Paper58ContainerProfile(
            source_manifest_sha256,
            port,
            ca_pem,
            database_binding,
            api_token,
            owner_database_url,
            actor_database_url,
        )
        _contents(profile)
        return profile
    except Exception:  # noqa: BLE001 -- fixed refusal omits credentials and PEM.
        raise Paper58ContainerProfileRefused(
            "paper58_container_profile_invalid"
        ) from None


def _check_directory(fd: int, directory: Path) -> os.stat_result:
    info = os.fstat(fd)
    _require(
        directory.resolve(strict=True) == directory
        and _identity(directory.lstat()) == _identity(info)
        and stat.S_ISDIR(info.st_mode)
        and not os.fstatvfs(fd).f_flag & os.ST_RDONLY
    )
    return info


def _set_owner(fd: int, uid: int, gid: int) -> None:
    info = os.fstat(fd)
    if (info.st_uid, info.st_gid) != (uid, gid):
        os.fchown(fd, uid, gid)


def _write_member(fd: int, name: str, raw: bytes, uid: int, gid: int) -> os.stat_result:
    member = os.open(
        name,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
        dir_fd=fd,
    )
    with os.fdopen(member, "wb") as stream:
        _set_owner(member, uid, gid)
        os.fchmod(member, 0o600)
        _require(stream.write(raw) == len(raw))
        stream.flush()
        os.fsync(member)
        info = os.fstat(member)
    _require(
        info.st_nlink == 1
        and stat.S_ISREG(info.st_mode)
        and (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (uid, gid, 0o600)
        and _file_state(os.stat(name, dir_fd=fd, follow_symlinks=False))
        == _file_state(info)
    )
    return info


def _read_back(
    fd: int, name: str, raw: bytes, expected: os.stat_result, *, maximum: int
) -> None:
    _require(_read_regular(fd, name, maximum, private=False) == raw)
    _require(
        _file_state(os.stat(name, dir_fd=fd, follow_symlinks=False))
        == _file_state(expected)
    )


def _publish(
    fd: int, directory: Path, contents: dict[str, bytes], uid: int, gid: int
) -> None:
    current = _check_directory(fd, directory)
    _require(
        current.st_uid == os.geteuid()
        and stat.S_IMODE(current.st_mode) in (0o700, 0o755)
        and not os.listdir(fd)
    )
    # An interrupted publication retains this exclusive claim. The runtime's
    # exact member check refuses that volume, and this builder never resumes it.
    lock = _write_member(
        fd, _LOCK, b"paper58-container-profile-v1\n", os.geteuid(), os.getegid()
    )
    _require(set(os.listdir(fd)) == {_LOCK})
    os.fchmod(fd, 0o700)
    os.fsync(fd)
    data = {name: contents[name] for name in (*_SECRET_NAMES, _CA)}
    entries = {
        name: _write_member(fd, name, raw, uid, gid) for name, raw in data.items()
    }
    for name, raw in data.items():
        _read_back(
            fd,
            name,
            raw,
            entries[name],
            maximum=_CA_LIMIT if name == _CA else _FILE_LIMIT,
        )

    profile_bytes = contents[_PROFILE]
    pending = _write_member(fd, _PENDING, profile_bytes, uid, gid)
    _read_back(fd, _PENDING, profile_bytes, pending, maximum=_FILE_LIMIT)
    _require(set(os.listdir(fd)) == {*data, _LOCK, _PENDING})
    os.link(_PENDING, _PROFILE, src_dir_fd=fd, dst_dir_fd=fd, follow_symlinks=False)
    linked = os.stat(_PROFILE, dir_fd=fd, follow_symlinks=False)
    _require(
        _identity(linked) == _identity(pending)
        and linked.st_nlink == 2
        and _file_state(os.stat(_PENDING, dir_fd=fd, follow_symlinks=False))
        == _file_state(linked)
    )
    os.unlink(_PENDING, dir_fd=fd)
    ready = os.stat(_PROFILE, dir_fd=fd, follow_symlinks=False)
    _require(_identity(ready) == _identity(pending))
    _read_back(fd, _PROFILE, profile_bytes, ready, maximum=_FILE_LIMIT)
    _set_owner(fd, uid, gid)
    current = _check_directory(fd, directory)
    _require(
        (current.st_uid, current.st_gid, stat.S_IMODE(current.st_mode))
        == (uid, gid, 0o700)
        and set(os.listdir(fd)) == {*_PROFILE_MEMBERS, _LOCK}
        and _file_state(os.stat(_LOCK, dir_fd=fd, follow_symlinks=False))
        == _file_state(lock)
    )
    # The last unlink makes the previously verified exact profile visible to
    # the launcher. Flush all material before removing the publication claim.
    os.fsync(fd)
    os.unlink(_LOCK, dir_fd=fd)
    os.fsync(fd)
    _check_directory(fd, directory)
    _require(set(os.listdir(fd)) == _PROFILE_MEMBERS)


def publish_paper58_container_profile_v1(
    directory: Path,
    profile: Paper58ContainerProfile,
    *,
    uid: int,
    gid: int,
) -> str:
    """Write once to an empty dedicated Linux volume and return the profile SHA256."""
    try:
        _require(
            sys.platform == "linux"
            and type(directory) is type(Path())
            and directory.is_absolute()
            and ".." not in directory.parts
            and type(uid) is int
            and 0 < uid < 2**32 - 1
            and type(gid) is int
            and 0 < gid < 2**32 - 1
            and os.geteuid() in (0, uid)
            and directory.resolve(strict=True) == directory
        )
        contents = _contents(profile)
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            _publish(fd, directory, contents, uid, gid)
        finally:
            os.close(fd)
        return _sha(contents[_PROFILE])
    except Exception:  # noqa: BLE001 -- fixed refusal omits private paths and bytes.
        raise Paper58ContainerProfileRefused(
            "paper58_container_profile_publication_refused"
        ) from None
