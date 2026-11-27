"""Simulate Docker's lifecycle boundary without opening the local daemon."""

import errno
import io
import json
import stat
import sys
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from scripts import prepare_local_analysis_installation as installer
from scripts import recover_paper58_docker_socket_v1 as recovery
from scripts.provision_paper58_docker_v1 import Paper58DockerProvisionRefused


@pytest.fixture
def lab(tmp_path, monkeypatch):
    install_id = "a" * 32
    project = f"ctcc-analysis-{install_id}"
    socket_volume = project + "_analysis_socket"
    image = "sha256:" + "b" * 64
    verified = {
        "installation_id": install_id,
        "project_name": project,
        "source_manifest_sha256": "c" * 64,
        "source_commit": "d" * 40,
        "source_tree": "e" * 40,
    }
    volumes = {
        **{
            f"{project}-{name}": {"org.ctcc.paper58.installation": install_id}
            for name in ("postgres-data", "postgres-tls", "paper-profile")
        },
        **{
            f"{project}_{name}": {
                "com.docker.compose.project": project,
                "com.docker.compose.volume": name,
            }
            for name in ("analysis_socket", "redis_data")
        },
    }

    class Docker:
        def __init__(self):
            self.removals = []
            self.probes = []
            self.fault = None
            self.removed = False

        def inspect(self, stage, kind, name):
            if kind == "image":
                assert name == project + ":" + "c" * 12
                return {
                    "Id": image,
                    "Os": "linux",
                    "Architecture": "amd64",
                    "Config": {
                        "User": "ctcc",
                        "Labels": {
                            "org.opencontainers.image.revision": verified[
                                "source_commit"
                            ],
                            "org.ctcc.source.tree": verified["source_tree"],
                        },
                    },
                }
            assert kind == "volume" and name in volumes
            labels = dict(volumes[name])
            if name == socket_volume and self.fault == "foreign":
                labels["com.docker.compose.project"] = "another_project"
            changed = self.probes and (
                (name == socket_volume and self.fault == "replaced")
                or (name.endswith("-paper-profile") and self.fault == "durable")
            )
            return {
                "Name": name,
                "Scope": "local",
                "Driver": "local",
                "Options": None,
                "Labels": labels,
                "CreatedAt": "replacement" if changed else "original",
            }

        def task(self, *args):
            self.probes.append(args)
            assert args[0] == "recover_socket_probe"
            assert args[1].startswith(project + "-socket-check-")
            assert args[2:] == (
                "--network",
                "none",
                "--read-only",
                "--cap-drop",
                "ALL",
                "--pids-limit",
                "24",
                "--mount",
                f"type=volume,source={socket_volume},target=/run/ctcc-analysis,volume-nocopy,readonly",
                "--entrypoint",
                "python",
                image,
                "-B",
                "-m",
                recovery._MODULE,
                "--probe-native",
                verified["source_manifest_sha256"],
            )
            return {
                "status": "REFUSED"
                if self.fault == "not_stale"
                else "STALE_SOCKET_CONFIRMED"
            }

        def call(self, stage, *args):
            if args[:2] == ("container", "ls"):
                assert args in (
                    (
                        "container",
                        "ls",
                        "--all",
                        "--quiet",
                        "--filter",
                        f"label=com.docker.compose.project={project}",
                    ),
                    (
                        "container",
                        "ls",
                        "--all",
                        "--quiet",
                        "--filter",
                        f"volume={socket_volume}",
                    ),
                )
                return "owned_or_foreign_reference" if self.fault == "attached" else ""
            if args[:2] == ("volume", "rm"):
                self.removals.append(args)
                assert args == ("volume", "rm", socket_volume)
                if self.fault == "daemon_in_use":
                    raise Paper58DockerProvisionRefused(stage)
                self.removed = True
                return socket_volume
            assert args == (
                "volume",
                "ls",
                "--quiet",
                "--filter",
                f"name={socket_volume}",
            )
            assert self.removed
            return socket_volume if self.fault == "recreated" else ""

    docker = Docker()
    monkeypatch.setattr(recovery, "_Docker", lambda *_args: docker)
    monkeypatch.setattr(
        recovery, "verify", lambda path: verified if path == tmp_path else {}
    )
    return tmp_path, verified, docker, socket_volume


def test_stale_socket_removal_is_explicit_and_independently_read_back(
    lab, monkeypatch, capsys
):
    root, verified, docker, volume = lab
    monkeypatch.setattr(
        installer, "verify", lambda path: verified if path == root else {}
    )
    assert installer.main(["--check", str(root)]) == 0
    assert json.loads(capsys.readouterr().out) == verified
    assert docker.probes == docker.removals == []

    assert installer.main(["--recover-socket", str(root)]) == 0
    assert json.loads(capsys.readouterr().out) == {
        "schema": "ctcc.paper58.docker_socket_recovery.v1",
        "status": "STALE_SOCKET_VOLUME_REMOVED",
        "source_commit": verified["source_commit"],
        "transient_volume_absent": True,
        "durable_volume_identities_preserved": True,
        "execution_authority": False,
    }
    assert len(docker.probes) == 1
    assert docker.removals == [("volume", "rm", volume)]


@pytest.mark.parametrize(
    ("fault", "failure", "attempted"),
    [
        ("attached", "recover_socket_project_not_detached", False),
        ("foreign", "recover_socket_volume_identity", False),
        ("not_stale", "recover_socket_stale_marker_unverified", False),
        ("replaced", "recover_socket_volume_changed", False),
        ("durable", "recover_socket_durable_volume_changed", False),
        ("daemon_in_use", "recover_socket_removal_uncertain", True),
        ("recreated", "recover_socket_readback_uncertain", True),
    ],
)
def test_stale_socket_recovery_refuses_unsafe_or_unknown_states(
    lab, fault, failure, attempted
):
    root, verified, docker, volume = lab
    docker.fault = fault
    with pytest.raises(Paper58DockerProvisionRefused, match=failure):
        recovery.recover_stale_socket(root, verified)
    assert docker.removals == ([("volume", "rm", volume)] if attempted else [])


@pytest.mark.parametrize("connect_result", (errno.ECONNREFUSED, 0, errno.EACCES))
def test_native_probe_requires_a_stable_owned_socket_with_no_listener(
    monkeypatch, connect_result
):
    def metadata(kind, mode, size, inode):
        return SimpleNamespace(
            st_mode=kind | mode,
            st_ino=inode,
            st_dev=1,
            st_mtime_ns=4,
            st_ctime_ns=5,
            st_gid=100,
            st_uid=101,
            st_nlink=1,
            st_size=size,
        )

    directory = metadata(stat.S_IFDIR, 0o750, 0, 10)
    marker = metadata(stat.S_IFREG, 0o640, 0, 11)
    sock = metadata(stat.S_IFSOCK, 0o600, 0, 12)
    leaves = {".volume": marker, "api.sock": sock}

    class Client:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def settimeout(self, value):
            assert value == 2.0

        def connect_ex(self, path):
            assert path == "/run/ctcc-analysis/api.sock"
            return connect_result

    @contextmanager
    def held(path, *, modes, read_only):
        assert modes == (0o750,) and read_only
        yield 2

    fake_os = SimpleNamespace(
        geteuid=lambda: 101,
        getegid=lambda: 100,
        O_RDONLY=0,
        O_NOFOLLOW=1,
        O_NONBLOCK=2,
        fstat=lambda fd: {2: directory, 3: marker}[fd],
        listdir=lambda _fd: list(leaves),
        stat=lambda name, **_kw: leaves[name],
        open=lambda *_args, **_kw: 3,
        fdopen=lambda _fd, _mode: io.BytesIO(),
        fspath=lambda _path: "/run/ctcc-analysis/api.sock",
    )
    monkeypatch.setattr(recovery, "os", fake_os)
    monkeypatch.setattr(recovery, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setitem(
        sys.modules,
        "pwd",
        SimpleNamespace(getpwnam=lambda _name: SimpleNamespace(pw_uid=101, pw_gid=100)),
    )
    monkeypatch.setattr(recovery, "_directory", held)
    monkeypatch.setattr(recovery, "_verify_source", lambda _digest: None)
    monkeypatch.setattr(
        recovery,
        "_SOCKET",
        SimpleNamespace(
            name="api.sock", parent=SimpleNamespace(lstat=lambda: directory)
        ),
    )
    monkeypatch.setattr(
        recovery,
        "socket",
        SimpleNamespace(AF_UNIX=1, SOCK_STREAM=1, socket=lambda *_args: Client()),
    )
    if connect_result == errno.ECONNREFUSED:
        recovery._probe("f" * 64)
    else:
        with pytest.raises(Paper58DockerProvisionRefused, match="probe"):
            recovery._probe("f" * 64)
