"""Reset only the verified stopped Docker Paper project's transient socket volume."""

from __future__ import annotations

import errno
import json
import os
import re
import socket
import stat
import sys
from pathlib import Path
from secrets import token_hex

from scripts.prepare_local_analysis_installation import verify
from scripts.provision_paper58_docker_v1 import (
    _HEX64,
    _LABEL_INSTALL,
    _Docker,
    _mount,
    _need,
)
from scripts.run_paper58_container_v1 import (
    _SOCKET,
    _directory,
    _file_state,
    _verify_source,
)

_PROJECT_LABEL = "com.docker.compose.project"
_VOLUME_LABEL = "com.docker.compose.volume"
_ROLE = "analysis_socket"
_MARKER = ".volume"
_MODULE = "scripts.recover_paper58_docker_socket_v1"
_PROBE_RESULT = {"status": "STALE_SOCKET_CONFIRMED"}
_PROJECT_ID = re.compile(r"[a-f0-9]{32}\Z", re.ASCII)


def _volume(docker, name, labels):
    item = docker.inspect("recover_socket_volume_identity", "volume", name)
    actual = item.get("Labels")
    _need(
        item.get("Name") == name
        and item.get("Scope") == "local"
        and item.get("Driver") == "local"
        and item.get("Options") in (None, {})
        and type(item.get("CreatedAt")) is str
        and bool(item["CreatedAt"])
        and type(actual) is dict
        and all(actual.get(key) == value for key, value in labels.items()),
        "recover_socket_volume_identity",
    )
    return item


def _snapshot_volumes(docker, labels):
    return {name: _volume(docker, name, expected) for name, expected in labels.items()}


def _require_detached(docker, project, volume):
    for qualifier in (f"label={_PROJECT_LABEL}={project}", f"volume={volume}"):
        _need(
            not docker.call(
                "recover_socket_inventory",
                "container",
                "ls",
                "--all",
                "--quiet",
                "--filter",
                qualifier,
            ),
            "recover_socket_project_not_detached",
        )


def _image_id(docker, verified):
    name = verified["project_name"] + ":" + verified["source_manifest_sha256"][:12]
    image = docker.inspect("recover_socket_image_identity", "image", name)
    config = image.get("Config", {})
    labels = config.get("Labels", {})
    identity = image.get("Id")
    _need(
        type(identity) is str
        and identity.startswith("sha256:")
        and _HEX64.fullmatch(identity[7:])
        and image.get("Os") == "linux"
        and image.get("Architecture") == "amd64"
        and config.get("User") == "ctcc"
        and labels.get("org.opencontainers.image.revision") == verified["source_commit"]
        and labels.get("org.ctcc.source.tree") == verified["source_tree"],
        "recover_socket_image_identity",
    )
    return identity


def recover_stale_socket(installation: Path, verified: dict) -> dict:
    """Require an explicit stopped project and remove just its detached socket volume."""
    checked = verify(installation)
    install_id = checked["installation_id"]
    project = checked["project_name"]
    _need(
        checked == verified
        and _PROJECT_ID.fullmatch(install_id)
        and project == f"ctcc-analysis-{install_id}",
        "recover_socket_installation_identity",
    )
    nonce = token_hex(12)
    docker = _Docker(
        installation,
        checked,
        {_LABEL_INSTALL: install_id, "org.ctcc.paper58.socket-check": nonce},
    )
    volume = f"{project}_{_ROLE}"
    socket_labels = {_PROJECT_LABEL: project, _VOLUME_LABEL: _ROLE}
    durable_labels = {
        **{
            f"{project}-{role}": {_LABEL_INSTALL: install_id}
            for role in ("postgres-data", "postgres-tls", "paper-profile")
        },
        f"{project}_redis_data": {_PROJECT_LABEL: project, _VOLUME_LABEL: "redis_data"},
    }
    _require_detached(docker, project, volume)
    original = _volume(docker, volume, socket_labels)
    durable = _snapshot_volumes(docker, durable_labels)
    result = docker.task(
        "recover_socket_probe",
        f"{project}-socket-check-{nonce}",
        "--network",
        "none",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--pids-limit",
        "24",
        *_mount("volume", volume, _SOCKET.parent.as_posix(), read_only=True),
        "--entrypoint",
        "python",
        _image_id(docker, checked),
        "-B",
        "-m",
        _MODULE,
        "--probe-native",
        checked["source_manifest_sha256"],
    )
    _need(result == _PROBE_RESULT, "recover_socket_stale_marker_unverified")
    _need(verify(installation) == checked, "recover_socket_installation_identity")
    _need(
        _volume(docker, volume, socket_labels) == original,
        "recover_socket_volume_changed",
    )
    _need(
        _snapshot_volumes(docker, durable_labels) == durable,
        "recover_socket_durable_volume_changed",
    )
    _require_detached(docker, project, volume)
    # The daemon is the final attachment fence, including stopped containers and
    # containers from another project. This deliberately makes one attempt.
    _need(
        docker.call("recover_socket_removal_uncertain", "volume", "rm", volume)
        == volume,
        "recover_socket_removal_uncertain",
    )
    _require_detached(docker, project, volume)
    _need(
        _snapshot_volumes(docker, durable_labels) == durable,
        "recover_socket_durable_volume_changed",
    )
    present = docker.call(
        "recover_socket_readback_uncertain",
        "volume",
        "ls",
        "--quiet",
        "--filter",
        f"name={volume}",
    ).splitlines()
    _need(volume not in present, "recover_socket_readback_uncertain")
    return {
        "schema": "ctcc.paper58.docker_socket_recovery.v1",
        "status": "STALE_SOCKET_VOLUME_REMOVED",
        "source_commit": checked["source_commit"],
        "transient_volume_absent": True,
        "durable_volume_identities_preserved": True,
        "execution_authority": False,
    }


def _probe(manifest_sha256: str) -> None:
    _need(sys.platform == "linux" and _HEX64.fullmatch(manifest_sha256), "probe")
    from pwd import getpwnam

    user = getpwnam("ctcc")
    ownership = user.pw_uid, user.pw_gid
    _need(min(ownership) > 0 and (os.geteuid(), os.getegid()) == ownership, "probe")
    _verify_source(manifest_sha256)
    with _directory(_SOCKET.parent, modes=(0o750,), read_only=True) as fd:
        info = os.fstat(fd)
        _need((info.st_uid, info.st_gid) == ownership, "probe")
        directory = _file_state(info)
        _need(set(os.listdir(fd)) == {_MARKER, _SOCKET.name}, "probe")
        marker = os.stat(_MARKER, dir_fd=fd, follow_symlinks=False)
        stale = os.stat(_SOCKET.name, dir_fd=fd, follow_symlinks=False)
        _need(
            stat.S_ISREG(marker.st_mode)
            and marker.st_size == 0
            and stat.S_ISSOCK(stale.st_mode)
            and all(
                info.st_nlink == 1
                and (info.st_uid, info.st_gid) == ownership
                and stat.S_IMODE(info.st_mode) == mode
                for info, mode in ((marker, 0o640), (stale, 0o600))
            ),
            "probe",
        )
        marker_fd = os.open(
            _MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd
        )
        with os.fdopen(marker_fd, "rb") as stream:
            _need(_file_state(os.fstat(marker_fd)) == _file_state(marker), "probe")
            _need(stream.read(1) == b"", "probe")
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(2.0)
            code = client.connect_ex(os.fspath(_SOCKET))
            _need(code == errno.ECONNREFUSED, "probe")
        _need(
            set(os.listdir(fd)) == {_MARKER, _SOCKET.name}
            and _file_state(_SOCKET.parent.lstat()) == directory
            and _file_state(os.fstat(fd)) == directory
            and all(
                _file_state(os.stat(name, dir_fd=fd, follow_symlinks=False))
                == _file_state(original)
                for name, original in ((_MARKER, marker), (_SOCKET.name, stale))
            ),
            "probe",
        )


def main() -> int:
    try:
        _need(len(sys.argv) == 3 and sys.argv[1] == "--probe-native", "probe")
        _probe(sys.argv[2])
    except Exception:  # noqa: BLE001 -- The worker never prints file paths or diagnostics.
        print('{"status":"REFUSED"}')
        return 1
    print(json.dumps(_PROBE_RESULT, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
