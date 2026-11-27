"""Allocate and initialize a new, isolated Paper project on Windows Docker Desktop."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path
from secrets import token_hex

from scripts.prepare_local_analysis_installation import verify

_ENGINE = "npipe:////./pipe/dockerDesktopLinuxEngine"
_POSTGRES = "postgres:17-alpine@sha256:f02121de6f74d30d8a94cd1d9584125e2178d7e6c377d8130112d4e52d867995"
_POSTGRES_MANIFEST = (
    "sha256:aa90e97ee862e558111d34cfb8b2c4bec768c2b039fb791341686928560263b3"
)
_POSTGRES_CONFIG = (
    "sha256:79bd7c99e923138f136f8009d6bffa66e21e9d4fda5c0c561b00fc9c90cfe537"
)
_PG_DATA = "/var/lib/postgresql/data"
_TLS = "/run/ctcc-postgres-tls"
_PROFILE = "/run/ctcc-paper-profile"
_ADMIN = "/run/ctcc-provision-admin"
_API_TOKEN = "/run/ctcc-provision-api-token"
_WORKER = "scripts.paper58_container_provision_worker_v1"
_PLATFORM = "linux/amd64"
_LABEL_INSTALL = "org.ctcc.paper58.installation"
_LABEL_ATTEMPT = "org.ctcc.paper58.provision-attempt"
_HEX64 = re.compile(r"[0-9a-f]{64}\Z", re.ASCII)
_WORKER_REFUSAL = re.compile(
    r"(?:source|tls|profile|database|paper58_database_[a-z_]{1,40}_refused)\Z",
    re.ASCII,
)
_PG_BOOT = f"""\
test "$(id -u postgres)" = 70
test "$(id -g postgres)" = 70
test "$PGDATA" = {_PG_DATA}
test -z "$(ls -A "$PGDATA")"
exec /usr/local/bin/docker-entrypoint.sh postgres "$@"
"""
_CLEAN_CONTROL = f"""\
test ! -e {_PG_DATA}/postmaster.pid
result="$(LC_ALL=C pg_controldata {_PG_DATA})"
printf '%s\n' "$result" | grep -Eq '^Database cluster state:[[:space:]]+shut down$'
if [ "$1" = activate ]; then
    staged={_TLS}/pg_provision_hba.conf
    final={_TLS}/pg_hba.conf
    test -f "$staged" && test ! -L "$staged"
    test "$(stat -c '%u:%g:%a:%h' "$staged")" = '0:0:444:1'
    printf '%s  %s\n' 'e30f12ad59158383049bfeb9a27446afd5f0f5eb845fc396652d429c8e1b5e81' "$staged" | sha256sum -c - >/dev/null
    ln -T "$staged" "$final"
    sync -f {_TLS}
    rm -- "$staged"
    sync -f {_TLS}
    test "$(stat -c '%u:%g:%a:%h' "$final")" = '0:0:444:1'
fi
"""
_ENVIRONMENT = {
    "APPDATA",
    "COMSPEC",
    "LOCALAPPDATA",
    "PATH",
    "PROGRAMDATA",
    "PROGRAMFILES",
    "SYSTEMROOT",
    "TEMP",
    "TMP",
    "USERPROFILE",
    "WINDIR",
}


class Paper58DockerProvisionRefused(RuntimeError):
    """A redacted refusal identifies just the failed provisioning stage."""


class _SettledWorkerRefused(Paper58DockerProvisionRefused):
    """Docker independently observed that the one-shot worker stopped."""


def _need(condition, stage):
    if not condition:
        raise Paper58DockerProvisionRefused(stage) from None


def _mount(kind, source, target, *, read_only=False):
    _need(not any(char in source for char in ',\r\n"'), "provision_mount_invalid")
    return (
        "--mount",
        f"type={kind},source={source},target={target}"
        + (",volume-nocopy" if kind == "volume" else "")
        + (",readonly" if read_only else ""),
    )


class _Docker:
    def __init__(self, root, installation, labels):
        _need(os.name == "nt", "local_docker_desktop_required")
        names = (
            ("LOCALAPPDATA", "Programs/DockerDesktop/resources/bin/docker.exe"),
            ("PROGRAMFILES", "Docker/Docker/resources/bin/docker.exe"),
        )
        candidates = [
            Path(value, suffix) for name, suffix in names if (value := os.getenv(name))
        ]
        executable = next(
            (item for item in candidates if item.is_file() and item.resolve() == item),
            None,
        )
        _need(executable is not None, "local_docker_cli_missing")
        self.command = (str(executable), "--host", _ENGINE)
        self.root = root
        self.installation = installation
        self.labels = labels
        self.environment = {
            key: value
            for key, value in os.environ.items()
            if key.upper() in _ENVIRONMENT
        }

    def call(self, stage, *args, timeout=30, quiet=False):
        try:
            result = subprocess.run(
                (*self.command, *args),
                cwd=self.root,
                env=self.environment,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL if quiet else subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=timeout,
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            raise Paper58DockerProvisionRefused(stage) from None
        _need(
            result.returncode == 0 and (quiet or len(result.stdout) <= 512 * 1024),
            stage,
        )
        return "" if quiet else result.stdout.decode("utf-8").strip()

    def create_names(self, volumes, network, names, image):
        for kind, targets, options in (
            ("volume", volumes, ("ls", "-q")),
            ("network", (network,), ("ls", "--format", "{{.Name}}")),
            ("container", names, ("ls", "-a", "--format", "{{.Names}}")),
            ("image", (image,), ("ls", "--format", "{{.Repository}}:{{.Tag}}")),
        ):
            present = self.call("provision_inventory", kind, *options).splitlines()
            _need(
                not set(targets).intersection(present), "fresh_provision_names_occupied"
            )

    def inspect(self, stage, kind, identity):
        raw = self.call(stage, kind, "inspect", "--format", "{{json .}}", identity)
        value = json.loads(raw)
        _need(type(value) is dict, stage)
        return value

    def label_options(self):
        return tuple(
            option
            for key, value in self.labels.items()
            for option in ("--label", f"{key}={value}")
        )

    def owned(self, stage, kind, identity):
        item = self.inspect(stage, kind, identity)
        labels = (
            item.get("Config", {}).get("Labels")
            if kind == "container"
            else item.get("Labels")
        )
        _need(
            type(labels) is dict
            and all(labels.get(k) == v for k, v in self.labels.items()),
            stage,
        )
        return item

    def start(self, stage, name, *args):
        identity = self.call(
            stage,
            "run",
            "--detach",
            "--name",
            name,
            "--platform",
            _PLATFORM,
            "--pull",
            "never",
            "--restart",
            "no",
            *self.label_options(),
            "--security-opt",
            "no-new-privileges:true",
            *args,
        )
        _need(_HEX64.fullmatch(identity), stage)
        item = self.owned(stage, "container", identity)
        _need(item.get("Name") == "/" + name and item.get("Id") == identity, stage)
        return identity

    def stopped(self, stage, identity):
        state = self.owned(stage, "container", identity)["State"]
        _need(state.get("Status") == "exited" and state.get("Running") is False, stage)
        return state

    def task(self, stage, name, *args, timeout=180, logs=True):
        identity = self.start(stage, name, *args)
        status = self.call(stage, "container", "wait", identity, timeout=timeout)
        state = self.stopped(stage, identity)
        try:
            successful = (
                status == "0"
                and state.get("ExitCode") == 0
                and state.get("OOMKilled") is False
            )
            output = (
                self.call(stage, "container", "logs", identity)
                if logs or not successful
                else ""
            )
            self.call(stage, "container", "rm", identity)
            response = json.loads(output) if output else None
        except (Paper58DockerProvisionRefused, ValueError):
            raise _SettledWorkerRefused(stage) from None
        if not successful:
            if type(response) is dict and response.get("status") == "REFUSED":
                phase = response.get("stage")
                if type(phase) is str and _WORKER_REFUSAL.fullmatch(phase):
                    stage = stage + "_" + phase
            raise _SettledWorkerRefused(stage) from None
        return response


def _build_images(docker, image):
    installation = docker.installation
    docker.call(
        "provision_build",
        "compose",
        "--env-file",
        str(docker.root / "compose.env"),
        "--project-directory",
        str(docker.root),
        "-p",
        installation["project_name"],
        "-f",
        str(docker.root / "compose.yaml"),
        "build",
        "api",
        timeout=900,
        quiet=True,
    )
    product = docker.inspect("provision_image_identity", "image", image)
    config = product["Config"]
    labels = config["Labels"]
    _need(
        product.get("Os") == "linux"
        and product.get("Architecture") == "amd64"
        and config["User"] == "ctcc"
        and labels["org.opencontainers.image.revision"] == installation["source_commit"]
        and labels["org.ctcc.source.tree"] == installation["source_tree"]
        and product["Id"].startswith("sha256:")
        and _HEX64.fullmatch(product["Id"][7:]),
        "provision_image_identity",
    )
    docker.call(
        "provision_postgres_image",
        "pull",
        "--platform",
        _PLATFORM,
        _POSTGRES,
        timeout=600,
        quiet=True,
    )
    postgres = json.loads(
        docker.call(
            "provision_postgres_identity",
            "image",
            "inspect",
            "--platform",
            _PLATFORM,
            "--format",
            "{{json .}}",
            _POSTGRES,
        )
    )
    descriptor = postgres.get("Descriptor")
    index = _POSTGRES.split("@", 1)[1]
    recognized_refs = {f"postgres@{index}", f"docker.io/library/postgres@{index}"}
    _need(
        postgres.get("Os") == "linux"
        and postgres.get("Architecture") == "amd64"
        and bool(recognized_refs.intersection(postgres.get("RepoDigests", ())))
        and (
            descriptor is None
            and postgres["Id"] == _POSTGRES_CONFIG
            or type(descriptor) is dict
            and postgres["Id"] == descriptor.get("digest") == _POSTGRES_MANIFEST
            and descriptor.get("mediaType")
            == "application/vnd.oci.image.manifest.v1+json"
            and descriptor.get("platform") == {"architecture": "amd64", "os": "linux"}
        ),
        "provision_postgres_identity",
    )
    return product["Id"], postgres["Id"]


def _stop_and_verify(
    docker,
    postgres_container,
    network,
    control_name,
    data_volume,
    *,
    activate_tls_volume=None,
):
    docker.owned("provision_postgres_stop", "container", postgres_container)
    docker.call(
        "provision_postgres_stop",
        "container",
        "stop",
        "--signal",
        "SIGINT",
        "--timeout",
        "45",
        postgres_container,
        timeout=60,
    )
    stopped = docker.stopped("provision_postgres_stop", postgres_container)
    _need(
        stopped.get("ExitCode") == 0 and stopped.get("OOMKilled") is False,
        "provision_postgres_stop",
    )
    docker.call("provision_postgres_remove", "container", "rm", postgres_container)
    identity = docker.owned("provision_network_remove", "network", network)["Id"]
    docker.call("provision_network_remove", "network", "rm", identity)
    tls_mount = (
        _mount("volume", activate_tls_volume, _TLS) if activate_tls_volume else ()
    )
    docker.task(
        "provision_clean_control",
        control_name,
        "--read-only",
        "--network",
        "none",
        *_mount("volume", data_volume, _PG_DATA, read_only=True),
        *tls_mount,
        "--entrypoint",
        "sh",
        _POSTGRES,
        "-ceu",
        _CLEAN_CONTROL,
        "sh",
        "activate" if activate_tls_volume else "verify",
        logs=False,
    )


def provision_fresh(installation_root: Path, verified_installation: dict) -> dict:
    """Provision three new named volumes, without ever opening a prior installation."""
    expected = verify(installation_root)
    _need(
        type(verified_installation) is dict and expected == verified_installation,
        "provision_receipt_mismatch",
    )
    prefix = expected["project_name"]
    install_id = expected["installation_id"]
    manifest = expected["source_manifest_sha256"]
    labels = {_LABEL_INSTALL: install_id, _LABEL_ATTEMPT: token_hex(16)}
    data, tls, profile = (
        prefix + "-" + role
        for role in ("postgres-data", "postgres-tls", "paper-profile")
    )
    network = prefix + "-bootstrap"
    tls_task, pg_task, db_task, review_task, control_task = (
        prefix + "-bootstrap-" + role
        for role in ("tls", "postgres", "database", "profile-review", "control")
    )
    image = prefix + ":" + manifest[:12]
    docker = _Docker(installation_root, expected, labels)
    _need(
        docker.call(
            "local_docker_engine_unavailable",
            "info",
            "--format",
            "{{.OSType}} {{.Architecture}}",
        )
        in ("linux x86_64", "linux amd64"),
        "local_linux_amd64_engine_required",
    )
    docker.create_names(
        (data, tls, profile),
        network,
        (tls_task, pg_task, db_task, review_task, control_task),
        image,
    )
    product_image, postgres_image_id = _build_images(docker, image)
    for volume in (data, tls, profile):
        _need(
            docker.call(
                "provision_volume_create",
                "volume",
                "create",
                "--driver",
                "local",
                *docker.label_options(),
                volume,
            )
            == volume,
            "provision_volume_create",
        )
        item = docker.owned("provision_volume_identity", "volume", volume)
        _need(
            item.get("Driver") == "local" and not item.get("Options"),
            "provision_volume_identity",
        )
    result = docker.task(
        "provision_tls",
        tls_task,
        "--user",
        "0",
        "--network",
        "none",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,nodev,nosuid,noexec,mode=0700",
        *_mount("volume", tls, _TLS),
        "--entrypoint",
        "python",
        product_image,
        "-B",
        "-m",
        _WORKER,
        "prepare-tls",
        manifest,
    )
    _need(
        type(result) is dict
        and set(result) == {"status", "ca_sha256"}
        and result["status"] == "TLS_PREPARED"
        and _HEX64.fullmatch(result["ca_sha256"]),
        "provision_tls_receipt",
    )
    ca_sha256 = result["ca_sha256"]
    net_id = docker.call(
        "provision_network_create",
        "network",
        "create",
        "--driver",
        "bridge",
        "--internal",
        *docker.label_options(),
        network,
    )
    _need(_HEX64.fullmatch(net_id), "provision_network_identity")
    net = docker.owned("provision_network_identity", "network", net_id)
    _need(
        net.get("Name") == network
        and net.get("Internal") is True
        and net.get("Driver") == "bridge",
        "provision_network_identity",
    )
    password = (installation_root / "postgres_password").as_posix()
    api_token = (installation_root / "api_token").as_posix()
    postgres_container = docker.start(
        "provision_postgres_boot",
        pg_task,
        "--network",
        network,
        "--network-alias",
        "postgres",
        "--memory",
        "768m",
        "--cpus",
        "0.75",
        "--read-only",
        "--tmpfs",
        "/run/postgresql:rw,nodev,nosuid,mode=03775",
        "--tmpfs",
        "/tmp:rw,nodev,nosuid,mode=1777",
        *_mount("volume", data, _PG_DATA),
        *_mount("volume", tls, _TLS, read_only=True),
        *_mount("bind", password, _ADMIN, read_only=True),
        "--env",
        "POSTGRES_USER=ctcc",
        "--env",
        "POSTGRES_DB=ctcc",
        "--env",
        f"POSTGRES_PASSWORD_FILE={_ADMIN}",
        "--env",
        "POSTGRES_INITDB_ARGS=--auth-host=scram-sha-256 --auth-local=scram-sha-256 --locale=en_US.utf8 --encoding=UTF8",
        "--env",
        "POSTGRES_HOST_AUTH_METHOD=scram-sha-256",
        "--entrypoint",
        "sh",
        _POSTGRES,
        "-ceu",
        _PG_BOOT,
        "sh",
        "-c",
        "listen_addresses=*",
        "-c",
        "port=5432",
        "-c",
        "ssl=on",
        "-c",
        f"ssl_cert_file={_TLS}/server.pem",
        "-c",
        f"ssl_key_file={_TLS}/server.key",
        "-c",
        f"hba_file={_TLS}/pg_provision_hba.conf",
        "-c",
        "password_encryption=scram-sha-256",
        "-c",
        "log_statement=none",
        "-c",
        "log_min_error_statement=panic",
    )
    try:
        docker.task(
            "provision_database",
            db_task,
            "--network",
            network,
            "--user",
            "0",
            "--read-only",
            "--tmpfs",
            "/tmp:rw,nodev,nosuid,noexec,mode=0700",
            "--memory",
            "1g",
            "--cpus",
            "0.75",
            *_mount("volume", tls, _TLS, read_only=True),
            *_mount("volume", profile, _PROFILE),
            *_mount("bind", password, _ADMIN, read_only=True),
            *_mount("bind", api_token, _API_TOKEN, read_only=True),
            "--entrypoint",
            "python",
            product_image,
            "-B",
            "-m",
            _WORKER,
            "prepare-database",
            manifest,
            "--port",
            str(expected["host_port"]),
            "--ca-sha256",
            ca_sha256,
            timeout=420,
            logs=False,
        )
        result = docker.task(
            "provision_profile_readback",
            review_task,
            "--read-only",
            "--network",
            "none",
            "--env",
            f"CTCC_PAPER_PUBLIC_PORT={expected['host_port']}",
            *_mount("volume", profile, _PROFILE, read_only=True),
            "--entrypoint",
            "python",
            product_image,
            "-B",
            "-m",
            _WORKER,
            "confirm-profile",
            manifest,
        )
    except _SettledWorkerRefused:
        _stop_and_verify(docker, postgres_container, network, control_task, data)
        raise
    valid_profile = (
        type(result) is dict
        and set(result) == {"status", "profile_sha256"}
        and result["status"] == "PAPER58_PROFILE_CONFIRMED"
        and type(result["profile_sha256"]) is str
        and _HEX64.fullmatch(result["profile_sha256"]) is not None
    )
    _stop_and_verify(
        docker,
        postgres_container,
        network,
        control_task,
        data,
        activate_tls_volume=tls if valid_profile else None,
    )
    _need(valid_profile, "provision_database_receipt")
    return {
        "schema": "ctcc.paper58.docker_provision.v1",
        "status": "PAPER58_PROVISIONED_STARTUP_UNACCEPTED",
        "installation_id": install_id,
        "project_name": prefix,
        "source_commit": expected["source_commit"],
        "source_manifest_sha256": manifest,
        "paper_image_id": product_image,
        "postgres_image_id": postgres_image_id,
        "database_head": "0058",
        "ca_sha256": ca_sha256,
        "profile_sha256": result["profile_sha256"],
        "postgres_clean_stop_verified": True,
        "execution_authority": False,
    }
