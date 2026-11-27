"""Read the owned Docker Paper TLS dates without starting Paper or PostgreSQL."""

from __future__ import annotations

import argparse
import inspect
import io
import json
import os
import re
import stat
import subprocess
from contextlib import redirect_stdout
from datetime import UTC, datetime
from pathlib import Path
from secrets import token_hex

from scripts import prepare_local_analysis_installation as installer
from scripts.evidence_json import read_evidence_json
from scripts.provision_paper58_docker_v1 import (
    _ENVIRONMENT,
    _HEX64,
    _LABEL_ATTEMPT,
    _LABEL_INSTALL,
    Paper58DockerProvisionRefused,
    _Docker,
    _mount,
    _need,
)
from scripts.recover_paper58_docker_socket_v1 import _image_id, _volume

_LEGACY_SOURCE = (
    "372138454a8ab6c9ed3040053dc8e688295040a2",
    "346007f100fd288b805d8f851a51a6131d1a15f9",
    "f429f8bd7fd6e41b2708a7f9638ba3b4815e42ecd66e5addc53ff114579ce305",
)
_LEGACY_IMAGE = (
    "sha256:f2f8dfc7e19eceb70c220e47ad4a016b55dad8d0a54bf75d5b715dba39c6b4e2"
)
_FIELDS = {
    "schema",
    "installation_id",
    "host_port",
    "source_root",
    "source_manifest_sha256",
    "source_commit",
    "source_tree",
    "template_sha256",
    "compose_env_sha256",
    "compose_sha256",
    "secret_sha256",
    "exchange_credentials_present",
    "trading_enabled",
}
_DATE_FIELDS = (
    "ca_not_before",
    "ca_not_after",
    "server_not_before",
    "server_not_after",
)
_HASH_FIELDS = ("ca_sha256", "server_sha256")
_HEX32 = re.compile(r"[a-f0-9]{32}\Z", re.ASCII)
_INPUT_STAGE = "paper58_tls_installation_refused"
_PROBE_STAGE = "paper58_tls_probe_refused"


def _git_read(source: Path, *arguments: str) -> str:
    result = subprocess.run(
        (
            "git",
            "--no-optional-locks",
            "-c",
            "core.fsmonitor=false",
            "-C",
            str(source),
            *arguments,
        ),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        env={
            name: value
            for name, value in os.environ.items()
            if name.upper() in _ENVIRONMENT
        },
        timeout=10,
        check=False,
    )
    _need(result.returncode == 0 and len(result.stdout) <= 4096, _INPUT_STAGE)
    return result.stdout.decode("utf-8").strip()


def _legacy_source(source: Path) -> tuple[str, bytes, str, str]:
    _need(
        source.is_absolute()
        and source.resolve(strict=True) == source
        and source.is_dir()
        and not source.is_symlink()
        and not source.is_junction(),
        _INPUT_STAGE,
    )
    commit, tree, manifest = _LEGACY_SOURCE
    _need(
        Path(_git_read(source, "rev-parse", "--show-toplevel")).resolve(strict=True)
        == source
        and _git_read(source, "rev-parse", "--verify", "HEAD") == commit
        and _git_read(source, "rev-parse", "--verify", "HEAD^{tree}") == tree
        and not _git_read(source, "status", "--porcelain=v1", "--untracked-files=all"),
        _INPUT_STAGE,
    )
    manifest_path = source / "MANIFEST.sha256"
    _need(
        installer._sha(installer._read_regular(manifest_path, 2_000_000)) == manifest,
        _INPUT_STAGE,
    )
    with redirect_stdout(io.StringIO()):
        _need(installer.manifest.check_manifest(source, manifest_path), _INPUT_STAGE)
    template = installer._read_regular(
        source / "config/compose.local-analysis.template.yaml", 24_000
    )
    return manifest, template, commit, tree


def _check_members(root: Path) -> None:
    for name in (*installer._SECRET_NAMES, "compose.env"):
        path = root / name
        info = path.lstat()
        _need(
            stat.S_ISREG(info.st_mode)
            and info.st_nlink == 1
            and not path.is_symlink()
            and not path.is_junction()
            and (
                info.st_size == 0 if name == "compose.env" else 0 < info.st_size <= 4096
            ),
            _INPUT_STAGE,
        )


def _check_installation(installation: Path, deployment_source: Path | None) -> dict:
    # The regular installer verifies the values of two host credentials. A
    # certificate inventory only uses the protected installation metadata.
    installer._checked_root(installation)
    _need(
        {path.name for path in installation.iterdir()} == installer._MEMBERS,
        _INPUT_STAGE,
    )
    raw = installer._read_regular(installation / "installation.json", 4096)
    metadata = read_evidence_json(raw)
    _need(
        type(metadata) is dict
        and set(metadata) == _FIELDS
        and metadata["schema"] == "ctcc.local_analysis.installation.v2"
        and metadata["exchange_credentials_present"] is False
        and metadata["trading_enabled"] is False
        and type(metadata["secret_sha256"]) is dict
        and set(metadata["secret_sha256"]) == set(installer._SECRET_NAMES)
        and all(
            type(digest) is str and _HEX64.fullmatch(digest)
            for digest in metadata["secret_sha256"].values()
        ),
        _INPUT_STAGE,
    )
    install_id = metadata["installation_id"]
    port = metadata["host_port"]
    source = installer._SOURCE if deployment_source is None else deployment_source
    _need(
        type(install_id) is str
        and _HEX32.fullmatch(install_id)
        and installation.name == f"ctcc-analysis-{install_id}"
        and metadata["source_root"] == source.as_posix()
        and type(port) is int
        and 1024 <= port <= 65535
        and metadata["compose_env_sha256"] == installer._sha(b""),
        _INPUT_STAGE,
    )
    manifest, template, commit, tree = (
        installer._source_identity()
        if deployment_source is None
        else _legacy_source(source)
    )
    _need(
        metadata["source_commit"] == commit
        and metadata["source_tree"] == tree
        and metadata["source_manifest_sha256"] == manifest
        and metadata["template_sha256"] == installer._sha(template),
        _INPUT_STAGE,
    )
    rendered = installer._render(
        template,
        root=installation,
        install_id=install_id,
        source_manifest_sha256=manifest,
        source_commit=commit,
        source_tree=tree,
        host_port=port,
        source_root=source,
    )
    _need(
        metadata["compose_sha256"] == installer._sha(rendered)
        and installer._read_regular(installation / "compose.yaml", 32_768) == rendered,
        _INPUT_STAGE,
    )
    _check_members(installation)
    return {
        "installation_id": install_id,
        "project_name": installation.name,
        "source_commit": commit,
        "source_tree": tree,
        "source_manifest_sha256": manifest,
        "host_port": port,
        "record_sha256": installer._sha(raw),
    }


def _certificate_date(value: str) -> datetime:
    _need(type(value) is str and len(value) == 20 and value.endswith("Z"), _PROBE_STAGE)
    parsed = datetime.fromisoformat(value)
    _need(parsed.isoformat(timespec="seconds") == value[:-1] + "+00:00", _PROBE_STAGE)
    return parsed


def _checked_observation(response, now: datetime) -> tuple[str, dict]:
    _need(
        type(response) is dict and set(response) == {*_HASH_FIELDS, *_DATE_FIELDS},
        _PROBE_STAGE,
    )
    _need(
        all(
            type(response[k]) is str and _HEX64.fullmatch(response[k])
            for k in _HASH_FIELDS
        ),
        _PROBE_STAGE,
    )
    ca_start, ca_stop, server_start, server_stop = (
        _certificate_date(response[key]) for key in _DATE_FIELDS
    )
    _need(ca_start <= server_start < server_stop <= ca_stop, _PROBE_STAGE)
    if now < server_start:
        return "PAPER_TLS_NOT_YET_VALID", response
    if now >= server_stop:
        return "PAPER_TLS_EXPIRED", response
    return "PAPER_TLS_CURRENT", response


def _native_probe():
    # Transport this exact, bounded program into a previously provisioned
    # product image. That image need not contain the host inspector module.
    import hashlib
    import json
    import os
    import pwd
    import ssl
    import stat
    import subprocess
    import sys
    from datetime import UTC, datetime
    from pathlib import Path

    from scripts.evidence_json import read_evidence_json
    from scripts.paper58_container_provision_worker_v1 import _require_mount
    from scripts.run_paper58_container_v1 import (
        _CA,
        _PROFILE,
        _PROFILE_MEMBERS,
        _SCHEME,
        _directory,
        _file_state,
        _need,
        _read_regular,
        _valid_digest,
        _verify_source,
    )

    def openssl(*arguments, raw=None):
        result = subprocess.run(
            ("/usr/bin/openssl", *arguments),
            input=raw,
            capture_output=True,
            timeout=10,
            env={"LC_ALL": "C", "PATH": "/usr/bin:/bin"},
            check=False,
        )
        _need(
            result.returncode == 0 and len(result.stdout) <= 1024 and not result.stderr
        )
        return result.stdout.decode("ascii")

    def dates(raw):
        before, after = openssl(
            "x509", "-noout", "-startdate", "-enddate", raw=raw
        ).splitlines()
        _need(before.startswith("notBefore=") and after.startswith("notAfter="))
        return tuple(
            datetime.fromtimestamp(ssl.cert_time_to_seconds(line.split("=", 1)[1]), UTC)
            .isoformat(timespec="seconds")
            .replace("+00:00", "Z")
            for line in (before, after)
        )

    try:
        manifest, port = sys.argv[1:]
        user = pwd.getpwnam("ctcc")
        _need(
            user.pw_uid > 0
            and (os.geteuid(), os.getegid()) == (user.pw_uid, user.pw_gid)
        )
        _verify_source(manifest)
        tls = Path("/run/ctcc-postgres-tls")
        profile = Path("/run/ctcc-paper-profile")
        for path in (tls, profile):
            _require_mount(path, read_only=True)
        with (
            _directory(tls, read_only=True) as tls_fd,
            _directory(profile, modes=(0o500, 0o700), read_only=True) as profile_fd,
        ):
            tls_members = {
                "ca.pem": (0, 0o444),
                "server.pem": (0, 0o444),
                "server.key": (70, 0o600),
                "pg_hba.conf": (0, 0o444),
            }
            tls_info = os.fstat(tls_fd)
            _need(
                (tls_info.st_uid, tls_info.st_gid, stat.S_IMODE(tls_info.st_mode))
                == (0, 0, 0o755)
            )
            _need(set(os.listdir(tls_fd)) == set(tls_members))
            _need(set(os.listdir(profile_fd)) == _PROFILE_MEMBERS)
            states = {}
            for name, (owner, mode) in tls_members.items():
                info = os.stat(name, dir_fd=tls_fd, follow_symlinks=False)
                _need(
                    stat.S_ISREG(info.st_mode)
                    and info.st_nlink == 1
                    and (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode))
                    == (owner, owner, mode)
                )
                states[name] = _file_state(info)
            certificates = {
                (tls_fd, "ca.pem", False): _read_regular(
                    tls_fd, "ca.pem", 64 * 1024, private=False
                ),
                (tls_fd, "server.pem", False): _read_regular(
                    tls_fd, "server.pem", 64 * 1024, private=False
                ),
                (profile_fd, _CA, True): _read_regular(
                    profile_fd, _CA, 64 * 1024, private=True
                ),
                (profile_fd, _PROFILE, True): _read_regular(
                    profile_fd, _PROFILE, 4096, private=True
                ),
            }
            ca = certificates[(tls_fd, "ca.pem", False)]
            server = certificates[(tls_fd, "server.pem", False)]
            observed = read_evidence_json(certificates[(profile_fd, _PROFILE, True)])
            ca_sha = hashlib.sha256(ca).hexdigest()
            _need(
                type(observed) is dict
                and observed.get("schema") == _SCHEME
                and observed.get("source_manifest_sha256") == manifest
                and type(observed.get("port")) is int
                and str(observed["port"]) == port
                and _valid_digest(observed.get("ca_sha256"))
                and observed["ca_sha256"] == ca_sha
                and certificates[(profile_fd, _CA, True)] == ca
            )
            # The date verdict below is independent of signature/host checks.
            # This flag is used only by this offline evidence collector.
            openssl(
                "verify",
                "-no_check_time",
                "-no-CApath",
                "-no-CAstore",
                "-CAfile",
                str(tls / "ca.pem"),
                "-purpose",
                "sslserver",
                "-verify_hostname",
                "postgres",
                str(tls / "server.pem"),
            )
            ca_start, ca_stop = dates(ca)
            server_start, server_stop = dates(server)
            for (fd, name, private), prior in certificates.items():
                maximum = 4096 if name == _PROFILE else 64 * 1024
                _need(_read_regular(fd, name, maximum, private=private) == prior)
            _need(
                set(os.listdir(tls_fd)) == set(tls_members)
                and set(os.listdir(profile_fd)) == _PROFILE_MEMBERS
                and all(
                    _file_state(os.stat(name, dir_fd=tls_fd, follow_symlinks=False))
                    == prior
                    for name, prior in states.items()
                )
            )
            print(
                json.dumps(
                    {
                        "ca_sha256": ca_sha,
                        "server_sha256": hashlib.sha256(server).hexdigest(),
                        "ca_not_before": ca_start,
                        "ca_not_after": ca_stop,
                        "server_not_before": server_start,
                        "server_not_after": server_stop,
                    },
                    sort_keys=True,
                )
            )
    except Exception:  # noqa: BLE001 -- never print native paths or private data.
        print('{"status":"REFUSED"}')
        raise SystemExit(1) from None


def inspect_tls(installation: Path, deployment_source: Path | None = None) -> dict:
    checked = _check_installation(installation, deployment_source)
    install_id = checked["installation_id"]
    project = checked["project_name"]
    nonce = token_hex(12)
    labels = {_LABEL_INSTALL: install_id}
    docker = _Docker(
        installation, checked, {**labels, "org.ctcc.paper58.tls-check": nonce}
    )
    tls, profile = f"{project}-postgres-tls", f"{project}-paper-profile"
    tls_before, profile_before = (
        _volume(docker, name, labels) for name in (tls, profile)
    )
    attempt = tls_before["Labels"].get(_LABEL_ATTEMPT)
    _need(
        type(attempt) is str
        and _HEX32.fullmatch(attempt)
        and profile_before["Labels"].get(_LABEL_ATTEMPT) == attempt,
        _PROBE_STAGE,
    )
    image = _image_id(docker, checked)
    _need(deployment_source is None or image == _LEGACY_IMAGE, _PROBE_STAGE)
    response = docker.task(
        _PROBE_STAGE,
        f"{project}-tls-check-{nonce}",
        "--network",
        "none",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--pids-limit",
        "24",
        *_mount("volume", tls, "/run/ctcc-postgres-tls", read_only=True),
        *_mount("volume", profile, "/run/ctcc-paper-profile", read_only=True),
        "--entrypoint",
        "python",
        image,
        "-B",
        "-c",
        inspect.getsource(_native_probe) + "\n_native_probe()\n",
        checked["source_manifest_sha256"],
        str(checked["host_port"]),
    )
    _need(
        _volume(docker, tls, labels) == tls_before
        and _volume(docker, profile, labels) == profile_before
        and _check_installation(installation, deployment_source) == checked,
        _PROBE_STAGE,
    )
    now = datetime.now(UTC)
    status, observation = _checked_observation(response, now)
    return {
        "schema": "ctcc.paper58.docker_tls_inspection.v1",
        "status": status,
        "source_commit": checked["source_commit"],
        "observed_at_utc": now.isoformat(timespec="seconds").replace("+00:00", "Z"),
        **observation,
        "execution_authority": False,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("installation", type=Path)
    parser.add_argument("--deployment-source", type=Path)
    args = parser.parse_args(argv)
    try:
        observed = inspect_tls(args.installation.absolute(), args.deployment_source)
    except Paper58DockerProvisionRefused as error:
        print(json.dumps({"status": "REFUSED", "code": str(error)}))
        return 1
    except Exception:  # noqa: BLE001 -- no private paths or unreviewed details.
        print('{"status":"REFUSED","code":"paper58_tls_inspection_refused"}')
        return 1
    print(json.dumps(observed, sort_keys=True, separators=(",", ":")))
    return 0 if observed["status"] == "PAPER_TLS_CURRENT" else 1


if __name__ == "__main__":
    raise SystemExit(main())
