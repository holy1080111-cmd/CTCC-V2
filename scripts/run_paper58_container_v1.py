"""Run the owned Paper app in the verified Linux container profile."""

from __future__ import annotations

import hashlib
import io
import os
import re
import signal
import socket
import stat
import sys
from contextlib import contextmanager, redirect_stdout
from pathlib import Path

from scripts.evidence_json import read_evidence_json

_SOURCE = Path(__file__).resolve().parents[1]
_PROFILE_DIRECTORY = Path("/run/ctcc-paper-profile")
_PROFILE = "paper-profile.json"
_SCHEME = "ctcc.paper58.owned_linux_container_profile.v1"
_CA = "pg-ca.pem"
_SECRET_NAMES = ("api_token", "paper_owner_database_url", "paper_actor_database_url")
_PROFILE_MEMBERS = {_PROFILE, _CA, *_SECRET_NAMES}
_SOCKET = Path("/run/ctcc-analysis/api.sock")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z", re.ASCII)


class Paper58ContainerRefused(RuntimeError):
    """Fixed phase diagnostics exclude private paths and configuration values."""


def _need(value):
    if not value:
        raise ValueError("container_paper_admission_failed") from None


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _identity(info):
    return info.st_dev, info.st_ino


def _file_state(info):
    return (
        *_identity(info),
        info.st_mode,
        info.st_uid,
        info.st_gid,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


@contextmanager
def _directory(path, *, modes=None, read_only=False):
    _need(path.resolve(strict=True) == path)
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(descriptor)
        _need(stat.S_ISDIR(info.st_mode) and _identity(info) == _identity(path.lstat()))
        if modes is not None:
            _need(info.st_uid == os.geteuid() and stat.S_IMODE(info.st_mode) in modes)
        if read_only:
            _need(os.fstatvfs(descriptor).f_flag & os.ST_RDONLY)
        yield descriptor
    finally:
        os.close(descriptor)


def _read_regular(directory_fd, name, maximum, *, private):
    before = os.stat(name, dir_fd=directory_fd, follow_symlinks=False)
    _need(
        stat.S_ISREG(before.st_mode)
        and before.st_nlink == 1
        and 0 < before.st_size <= maximum
    )
    if private:
        _need(
            before.st_uid == os.geteuid()
            and stat.S_IMODE(before.st_mode) in (0o400, 0o600)
        )
    descriptor = os.open(
        name,
        os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
        dir_fd=directory_fd,
    )
    with os.fdopen(descriptor, "rb") as stream:
        expected = _file_state(before)
        _need(_file_state(os.fstat(stream.fileno())) == expected)
        raw = stream.read(maximum + 1)
        _need(
            len(raw) == before.st_size
            and _file_state(os.fstat(stream.fileno())) == expected
            and _file_state(os.stat(name, dir_fd=directory_fd, follow_symlinks=False))
            == expected
        )
    return raw


def _read_inputs(directory_fd):
    _need(_identity(os.fstat(directory_fd)) == _identity(_PROFILE_DIRECTORY.lstat()))
    _need(set(os.listdir(directory_fd)) == _PROFILE_MEMBERS)
    return {
        name: _read_regular(
            directory_fd, name, 64 * 1024 if name == _CA else 4096, private=True
        )
        for name in sorted(_PROFILE_MEMBERS)
    }


def _valid_digest(value):
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _profile(inputs):
    value = read_evidence_json(inputs[_PROFILE])
    _need(
        type(value) is dict
        and set(value)
        == {
            "schema",
            "source_manifest_sha256",
            "port",
            "secret_files_sha256",
            "ca_sha256",
            "database_binding",
        }
        and value["schema"] == _SCHEME
        and _valid_digest(value["source_manifest_sha256"])
        and _valid_digest(value["ca_sha256"])
    )
    port = value["port"]
    _need(
        type(port) is int
        and 1024 <= port <= 65535
        and os.environ.get("CTCC_PAPER_PUBLIC_PORT") == str(port)
    )
    hashes = value["secret_files_sha256"]
    _need(
        type(hashes) is dict
        and set(hashes) == set(_SECRET_NAMES)
        and all(
            _valid_digest(hashes[name]) and _sha(inputs[name]) == hashes[name]
            for name in _SECRET_NAMES
        )
        and _sha(inputs[_CA]) == value["ca_sha256"]
    )
    binding = value["database_binding"]
    oid_fields = ("database_oid", "owner_oid", "actor_oid")
    _need(
        type(binding) is dict
        and set(binding) == {"system_sha256", *oid_fields}
        and _valid_digest(binding["system_sha256"])
        and all(
            type(binding[name]) is int and 16384 <= binding[name] < 2**32
            for name in oid_fields
        )
        and binding["owner_oid"] != binding["actor_oid"]
    )
    return value


def _verify_source(expected_manifest_sha256):
    from scripts.manifest import check_manifest
    from scripts.verify_dependency_lock import verify_lock

    _need(
        Path(__file__).resolve(strict=True)
        == _SOURCE / "scripts/run_paper58_container_v1.py"
        and Path.cwd().resolve(strict=True) == _SOURCE
    )
    with (
        _directory(_SOURCE, read_only=True) as directory_fd,
        redirect_stdout(io.StringIO()),
    ):
        raw = _read_regular(directory_fd, "MANIFEST.sha256", 2_000_000, private=False)
        _need(_sha(raw) == expected_manifest_sha256)
        _need(check_manifest(_SOURCE, _SOURCE / "MANIFEST.sha256"))
        verify_lock(_SOURCE, "linux")
        _need(
            _read_regular(directory_fd, "MANIFEST.sha256", 2_000_000, private=False)
            == raw
        )


def _secret_text(raw):
    value = raw.decode("utf-8")
    _need(
        value == value.strip()
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )
    return value


def _verified_app(profile, inputs):
    from app.core.owned_paper58_runtime_v1 import Paper58DatabaseBinding, _routes
    from app.database.native_pg_tls_v1 import verified_native_pg_tls_context_v1

    token, owner_url, actor_url = (_secret_text(inputs[name]) for name in _SECRET_NAMES)
    owner, actor = _routes(owner_url, actor_url)
    _need(owner.password and actor.password)
    ca = _PROFILE_DIRECTORY / _CA
    verified_native_pg_tls_context_v1(ca, profile["ca_sha256"])
    expected = Paper58DatabaseBinding(**profile["database_binding"])

    from app.api.paper58_owned_http_v1 import build_owned_paper58_app_v1

    return build_owned_paper58_app_v1(
        owner_database_url=owner_url,
        actor_database_url=actor_url,
        ca_file=ca,
        ca_sha256=profile["ca_sha256"],
        token=token,
        port=profile["port"],
        expected_database=expected,
    )


@contextmanager
def _owned_listener():
    with (
        _directory(_SOCKET.parent, modes=(0o700, 0o750)) as directory_fd,
        socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener,
    ):
        mask = os.umask(0o177)
        try:
            # Native bind has exclusive pathname semantics, including stale sockets.
            listener.bind(os.fspath(_SOCKET))
        finally:
            os.umask(mask)
        created = os.stat(_SOCKET.name, dir_fd=directory_fd, follow_symlinks=False)
        _need(
            stat.S_ISSOCK(created.st_mode)
            and stat.S_IMODE(created.st_mode) == 0o600
            and created.st_uid == os.geteuid()
        )
        try:
            yield listener
        finally:
            _need(
                _identity(os.fstat(directory_fd)) == _identity(_SOCKET.parent.lstat())
            )
            current = os.stat(_SOCKET.name, dir_fd=directory_fd, follow_symlinks=False)
            _need(_file_state(current) == _file_state(created))
            os.unlink(_SOCKET.name, dir_fd=directory_fd)


def _run_server(server, listener):
    def stop(_, _frame):
        server.should_exit = True

    previous = {}
    try:
        # Uvicorn re-raises a captured signal after lifespan shutdown. Keep
        # that replay in this process so its owned socket can be removed.
        for number in (signal.SIGINT, signal.SIGTERM):
            previous[number] = signal.signal(number, stop)
        server.run(sockets=[listener])
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)
    _need(
        server.started is True
        and server.force_exit is False
        and server.lifespan.startup_failed is False
        and server.lifespan.shutdown_failed is False
        and server.lifespan.error_occurred is False
        and server.lifespan.shutdown_event.is_set()
    )


def serve_paper58_container_v1() -> None:
    """Serve one owned app via AF_UNIX after the container's closed-mode check."""
    stage = "platform"
    try:
        _need(sys.platform == "linux")
        import fcntl

        stage = "profile"
        with _directory(
            _PROFILE_DIRECTORY, modes=(0o500, 0o700), read_only=True
        ) as directory_fd:
            fcntl.flock(directory_fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
            inputs = _read_inputs(directory_fd)
            profile = _profile(inputs)
            stage = "source"
            _verify_source(profile["source_manifest_sha256"])
            stage = "app"
            app = _verified_app(profile, inputs)
            _need(_read_inputs(directory_fd) == inputs)

            import uvicorn

            server = uvicorn.Server(
                uvicorn.Config(
                    app,
                    workers=1,
                    reload=False,
                    lifespan="on",
                    proxy_headers=False,
                    access_log=False,
                    log_level="critical",
                    log_config=None,
                    timeout_keep_alive=2,
                )
            )
            stage = "socket"
            with _owned_listener() as listener:
                stage = "lifespan"
                _run_server(server, listener)
    except (Exception, SystemExit):  # noqa: BLE001 -- Only a fixed phase can leave startup.
        raise Paper58ContainerRefused(f"container_paper_{stage}_refused") from None
