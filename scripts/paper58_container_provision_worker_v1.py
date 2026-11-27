"""One-time tasks for a newly allocated Docker Paper installation."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import hashlib
import json
import os
import pwd
import re
import ssl
import stat
import subprocess
import tempfile
from pathlib import Path
from secrets import token_hex

from scripts.run_paper58_container_v1 import _directory, _need, _verify_source

TLS_VOLUME = Path("/run/ctcc-postgres-tls")
PROFILE_VOLUME = Path("/run/ctcc-paper-profile")
ADMIN_INPUT = Path("/run/ctcc-provision-admin")
TOKEN_INPUT = Path("/run/ctcc-provision-api-token")
_POSTGRES_ID = 70  # Reviewed postgres:17-alpine image login UID and GID.
_BOOT_HBA = "pg_provision_hba.conf"
_HBA = (
    b"local all ctcc scram-sha-256\n"
    b"hostssl ctcc ctcc all scram-sha-256\n"
    b"hostssl ctcc_paper ctcc_paper_owner,ctcc_paper_actor all scram-sha-256\n"
)


class _ProvisionDatabaseRefused(RuntimeError):
    """Carry just the database provisioner's fixed refusal phase."""


def _openssl(*arguments: str):
    subprocess.run(
        ("/usr/bin/openssl", *arguments),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"},
        timeout=45,
        check=True,
    )


def _new_tls_material(root: Path) -> dict[str, bytes]:
    ca = str(root / "ca.pem")
    ca_key = str(root / "ca.key")
    key = str(root / "server.key")
    csr = str(root / "server.csr")
    cert = str(root / "server.pem")
    extension = root / "server.ext"
    extension.write_bytes(
        b"basicConstraints=critical,CA:FALSE\n"
        b"keyUsage=critical,digitalSignature,keyEncipherment\n"
        b"extendedKeyUsage=serverAuth\n"
        b"subjectAltName=DNS:postgres\n"
    )
    _openssl(
        "req",
        "-new",
        "-x509",
        "-newkey",
        "rsa:3072",
        "-noenc",
        "-sha256",
        "-days",
        "397",
        "-batch",
        "-config",
        "/dev/null",
        "-subj",
        "/CN=CTCC Paper Local CA",
        "-addext",
        "basicConstraints=critical,CA:TRUE,pathlen:0",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        ca_key,
        "-out",
        ca,
    )
    _openssl(
        "req",
        "-new",
        "-newkey",
        "rsa:3072",
        "-noenc",
        "-sha256",
        "-batch",
        "-config",
        "/dev/null",
        "-subj",
        "/CN=postgres",
        "-keyout",
        key,
        "-out",
        csr,
    )
    _openssl(
        "x509",
        "-req",
        "-in",
        csr,
        "-CA",
        ca,
        "-CAkey",
        ca_key,
        "-set_serial",
        "0x" + token_hex(16),
        "-days",
        "365",
        "-sha256",
        "-extfile",
        str(extension),
        "-out",
        cert,
    )
    _openssl(
        "verify",
        "-CAfile",
        ca,
        "-purpose",
        "sslserver",
        "-verify_hostname",
        "postgres",
        cert,
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert, key)
    return {
        name: (root / name).read_bytes()
        for name in ("server.pem", "server.key", "ca.pem")
    }


def _write_tls_file(directory_fd, name, raw, *, owner, mode):
    fd = os.open(
        name,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
        dir_fd=directory_fd,
    )
    with os.fdopen(fd, "wb") as file:
        _need(file.write(raw) == len(raw))
        file.flush()
        os.fchown(file.fileno(), owner, owner)
        os.fchmod(file.fileno(), mode)
        os.fsync(file.fileno())


def _require_mount(path, *, read_only):
    target = os.fsencode(path)
    with open("/proc/self/mountinfo", "rb") as stream:
        options = [
            fields[5].split(b",")
            for line in stream
            if (fields := line.split()) and len(fields) >= 6 and fields[4] == target
        ]
    _need(
        len(options) == 1
        and (b"ro" if read_only else b"rw") in options[0]
        and bool(os.statvfs(path).f_flag & os.ST_RDONLY) is read_only
    )


def _prepare_tls():
    _require_mount(TLS_VOLUME, read_only=False)
    with _directory(TLS_VOLUME) as descriptor:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        info = os.fstat(descriptor)
        _need(
            info.st_uid == 0
            and info.st_gid == 0
            and not (stat.S_IMODE(info.st_mode) & 0o022)
            and not os.listdir(descriptor)
        )
        with tempfile.TemporaryDirectory(prefix="paper58-tls-", dir="/tmp") as scratch:
            material = _new_tls_material(Path(scratch))
        os.fchmod(descriptor, 0o755)
        _write_tls_file(
            descriptor,
            "server.key",
            material["server.key"],
            owner=_POSTGRES_ID,
            mode=0o600,
        )
        _write_tls_file(
            descriptor, "server.pem", material["server.pem"], owner=0, mode=0o444
        )
        _write_tls_file(descriptor, "ca.pem", material["ca.pem"], owner=0, mode=0o444)
        _write_tls_file(descriptor, _BOOT_HBA, _HBA, owner=0, mode=0o444)
        os.fsync(descriptor)
    return {
        "status": "TLS_PREPARED",
        "ca_sha256": hashlib.sha256(material["ca.pem"]).hexdigest(),
    }


def _bound_input(path, pattern):
    _require_mount(path, read_only=True)
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        _need(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= 128)
        raw = stream.read(129)
        _need(info.st_size == len(raw) and re.fullmatch(pattern, raw) is not None)
        return raw.decode("ascii")


def _confirm_profile(manifest_sha256):
    from scripts.run_paper58_container_v1 import (
        _PROFILE,
        _profile,
        _read_inputs,
        _verified_app,
    )

    _require_mount(PROFILE_VOLUME, read_only=True)
    with _directory(PROFILE_VOLUME, modes=(0o500, 0o700), read_only=True) as fd:
        inputs = _read_inputs(fd)
        measured = _profile(inputs)
        _need(measured["source_manifest_sha256"] == manifest_sha256)
        _verified_app(measured, inputs)
    return {
        "status": "PAPER58_PROFILE_CONFIRMED",
        "profile_sha256": hashlib.sha256(inputs[_PROFILE]).hexdigest(),
    }


async def _prepare_database(manifest_sha256, port, ca_sha256):
    from scripts.paper58_container_provision_database_v1 import (
        Paper58DatabaseProvisionRefused,
        provision_fresh_paper58_database_v1,
    )
    from scripts.paper58_container_provision_files_v1 import (
        build_paper58_container_profile_v1,
        publish_paper58_container_profile_v1,
    )
    from scripts.run_paper58_container_v1 import _read_regular

    _require_mount(TLS_VOLUME, read_only=True)
    _require_mount(PROFILE_VOLUME, read_only=False)
    known_user = pwd.getpwnam("ctcc")
    password = _bound_input(ADMIN_INPUT, rb"[0-9a-f]{64}")
    token = _bound_input(TOKEN_INPUT, rb"[A-Za-z0-9_-]{48,128}")
    with (
        _directory(PROFILE_VOLUME) as profile_fd,
        _directory(TLS_VOLUME, read_only=True) as tls_fd,
    ):
        fcntl.flock(profile_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        _need(not os.listdir(profile_fd))
        ca_pem = _read_regular(tls_fd, "ca.pem", 64 * 1024, private=False)
        _need(hashlib.sha256(ca_pem).hexdigest() == ca_sha256)
        _need(_read_regular(tls_fd, _BOOT_HBA, 4096, private=False) == _HBA)
        try:
            binding, owner_url, actor_url = await provision_fresh_paper58_database_v1(
                admin_password=password,
                owner_password=token_hex(32),
                actor_password=token_hex(32),
                ca_file=TLS_VOLUME / "ca.pem",
                ca_sha256=ca_sha256,
            )
        except Paper58DatabaseProvisionRefused as error:
            raise _ProvisionDatabaseRefused(str(error)) from None
        profile = build_paper58_container_profile_v1(
            source_manifest_sha256=manifest_sha256,
            port=port,
            ca_pem=ca_pem,
            database_binding=binding,
            api_token=token,
            owner_database_url=owner_url,
            actor_database_url=actor_url,
        )
        profile_sha256 = publish_paper58_container_profile_v1(
            PROFILE_VOLUME, profile, uid=known_user.pw_uid, gid=known_user.pw_gid
        )
    return {
        "status": "PAPER58_PROFILE_PUBLISHED",
        "database_head": "0058",
        "profile_sha256": profile_sha256,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "command", choices=("prepare-tls", "prepare-database", "confirm-profile")
    )
    parser.add_argument("manifest_sha256")
    parser.add_argument("--port", type=int)
    parser.add_argument("--ca-sha256")
    args = parser.parse_args()
    stage = "source"
    try:
        _need(re.fullmatch(r"[0-9a-f]{64}", args.manifest_sha256))
        _need(
            os.geteuid()
            == (pwd.getpwnam("ctcc").pw_uid if args.command == "confirm-profile" else 0)
        )
        _verify_source(args.manifest_sha256)
        if args.command == "prepare-tls":
            stage = "tls"
            _need(args.port is None and args.ca_sha256 is None)
            result = _prepare_tls()
        elif args.command == "confirm-profile":
            stage = "profile"
            _need(args.port is None and args.ca_sha256 is None)
            result = _confirm_profile(args.manifest_sha256)
        else:
            stage = "database"
            _need(
                args.port is not None
                and 1024 <= args.port <= 65535
                and re.fullmatch(r"[0-9a-f]{64}", args.ca_sha256 or "")
            )
            result = asyncio.run(
                _prepare_database(args.manifest_sha256, args.port, args.ca_sha256)
            )
    except _ProvisionDatabaseRefused as error:
        print(json.dumps({"status": "REFUSED", "stage": str(error)}))
        return 1
    except Exception:  # noqa: BLE001 - workers report only a fixed phase
        print(json.dumps({"status": "REFUSED", "stage": stage}))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
