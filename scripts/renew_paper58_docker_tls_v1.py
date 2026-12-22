"""Renew the dedicated, detached Docker Paper installation's PostgreSQL TLS."""

from __future__ import annotations

from pathlib import Path

from scripts.inspect_paper58_docker_tls_v1 import inspect_tls
from scripts.prepare_local_analysis_installation import verify
from scripts.provision_paper58_docker_v1 import (
    _HEX64,
    _LABEL_ATTEMPT,
    _LABEL_INSTALL,
    _Docker,
    _mount,
    _need,
)
from scripts.recover_paper58_docker_socket_v1 import (
    _PROJECT_ID,
    _PROJECT_LABEL,
    _VOLUME_LABEL,
    _image_id,
    _snapshot_volumes,
)

_MODULE = "scripts.renew_paper58_container_tls_v1"
_WORK_LABEL = "org.ctcc.paper58.tls-renewal"
_TLS = "/run/ctcc-postgres-tls"
_PROFILE = "/run/ctcc-paper-profile"
_STAGE = "renew_tls_worker"


def _inventory(docker, project, install_id):
    labels = {
        f"{project}-{role}": {_LABEL_INSTALL: install_id}
        for role in ("postgres-data", "postgres-tls", "paper-profile")
    }
    redis = f"{project}_redis_data"
    present = docker.call(
        "renew_tls_volume_inventory",
        "volume",
        "ls",
        "--quiet",
        "--filter",
        f"name={redis}",
    ).splitlines()
    if redis in present:
        labels[redis] = {_PROJECT_LABEL: project, _VOLUME_LABEL: "redis_data"}
    volumes = _snapshot_volumes(docker, labels)
    attempts = [
        volumes[name]["Labels"].get(_LABEL_ATTEMPT) for name in labels if name != redis
    ]
    _need(
        all(type(value) is str and _PROJECT_ID.fullmatch(value) for value in attempts)
        and len(set(attempts)) == 1,
        "renew_tls_volume_identity",
    )
    return volumes


def _require_detached(docker, project, volumes):
    filters = (
        f"label={_PROJECT_LABEL}={project}",
        *(f"volume={name}" for name in volumes),
    )
    for qualifier in filters:
        _need(
            not docker.call(
                "renew_tls_container_inventory",
                "container",
                "ls",
                "--all",
                "--quiet",
                "--filter",
                qualifier,
            ),
            "renew_tls_project_not_detached",
        )


def _worker_args(action, checked):
    return (
        "-B",
        "-m",
        _MODULE,
        action,
        checked["source_manifest_sha256"],
        checked["installation_id"],
    )


def _remove_exited_worker(docker, name, image, checked, mounts):
    """Handle a host interruption without stopping or deleting persistent resources."""
    stage = "renew_tls_prior_worker_unsettled"
    ids = docker.call(
        stage,
        "container",
        "ls",
        "--all",
        "--quiet",
        "--no-trunc",
        "--filter",
        f"name=^/{name}$",
    ).splitlines()
    if not ids:
        return
    _need(len(ids) == 1 and _HEX64.fullmatch(ids[0]), stage)
    identity = ids[0]
    worker = docker.owned(stage, "container", identity)
    configuration = worker.get("Config", {})
    mount_records = worker.get("Mounts", ())
    actual = {
        (m.get("Name"), m.get("Destination"))
        for m in mount_records
        if m.get("Type") == "volume" and m.get("RW") is True
    }
    _need(
        worker.get("Name") == "/" + name
        and worker.get("Id") == identity
        and worker.get("Image") == image
        and configuration.get("Entrypoint") == ["python"]
        and tuple(configuration.get("Cmd", ()))
        in (_worker_args("renew", checked), _worker_args("resume", checked))
        and worker.get("HostConfig", {}).get("NetworkMode") == "none"
        and actual == set(mounts)
        and sum(m.get("Type") == "volume" for m in mount_records) == len(mounts)
        and all(
            m.get("Type") == "volume"
            or (m.get("Type") == "tmpfs" and m.get("Destination") == "/tmp")
            for m in mount_records
        ),
        stage,
    )
    docker.stopped(stage, identity)
    docker.call(stage, "container", "rm", identity)


def renew_tls(installation: Path, verified: dict, *, resume: bool) -> dict:
    """Replace only TLS and the CA pin in an otherwise unchanged installation."""
    checked = verify(installation)
    install_id = checked["installation_id"]
    project = checked["project_name"]
    manifest = checked["source_manifest_sha256"]
    _need(
        checked == verified
        and _PROJECT_ID.fullmatch(install_id)
        and _HEX64.fullmatch(manifest)
        and project == f"ctcc-analysis-{install_id}"
        and type(resume) is bool,
        "renew_tls_installation_identity",
    )
    docker = _Docker(
        installation, checked, {_LABEL_INSTALL: install_id, _WORK_LABEL: manifest}
    )
    image = _image_id(docker, checked)
    name = f"{project}-tls-renewal"
    mounts = ((f"{project}-postgres-tls", _TLS), (f"{project}-paper-profile", _PROFILE))
    before = _inventory(docker, project, install_id)
    protected = tuple(
        dict.fromkeys((*before, f"{project}_redis_data", f"{project}_analysis_socket"))
    )
    if resume:
        _remove_exited_worker(docker, name, image, checked, mounts)
    _require_detached(docker, project, protected)
    previous = None
    if not resume:
        prior = inspect_tls(installation)
        _need(
            prior["status"] in ("PAPER_TLS_CURRENT", "PAPER_TLS_EXPIRED"),
            "renew_tls_previous_chain",
        )
        previous = prior["ca_sha256"]
        _need(
            _inventory(docker, project, install_id) == before,
            "renew_tls_volume_changed",
        )
        _require_detached(docker, project, protected)
    response = docker.task(
        _STAGE,
        name,
        "--user",
        "0:0",
        "--network",
        "none",
        "--read-only",
        "--tmpfs",
        "/tmp:rw,nodev,nosuid,noexec,mode=0700",
        "--cap-drop",
        "ALL",
        "--cap-add",
        "CHOWN",
        "--cap-add",
        "DAC_OVERRIDE",
        "--cap-add",
        "FOWNER",
        "--pids-limit",
        "24",
        "--env",
        f"CTCC_PAPER_PUBLIC_PORT={checked['host_port']}",
        *_mount("volume", *mounts[0]),
        *_mount("volume", *mounts[1]),
        "--entrypoint",
        "python",
        image,
        *_worker_args("resume" if resume else "renew", checked),
    )
    _need(
        type(response) is dict
        and set(response) == {"status", "previous_ca_sha256", "ca_sha256"}
        and response["status"] == "PAPER_TLS_RENEWED"
        and all(
            type(response[key]) is str and _HEX64.fullmatch(response[key])
            for key in ("previous_ca_sha256", "ca_sha256")
        )
        and response["previous_ca_sha256"] != response["ca_sha256"]
        and (previous is None or previous == response["previous_ca_sha256"]),
        "renew_tls_worker_readback",
    )
    _require_detached(docker, project, protected)
    observed = inspect_tls(installation)
    _need(
        observed["status"] == "PAPER_TLS_CURRENT"
        and observed["ca_sha256"] == response["ca_sha256"],
        "renew_tls_independent_readback",
    )
    _require_detached(docker, project, protected)
    _need(_inventory(docker, project, install_id) == before, "renew_tls_volume_changed")
    _need(verify(installation) == checked, "renew_tls_installation_identity")
    return {
        "schema": "ctcc.paper58.docker_tls_renewal.v1",
        **response,
        "source_commit": checked["source_commit"],
        "server_sha256": observed["server_sha256"],
        "server_not_after": observed["server_not_after"],
        "durable_volume_identities_preserved": True,
        "execution_authority": False,
    }
