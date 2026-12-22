"""Exercise TLS renewal authority without connecting to Windows Docker Desktop."""

import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from scripts import prepare_local_analysis_installation as installer
from scripts import renew_paper58_docker_tls_v1 as renewal
from scripts.provision_paper58_docker_v1 import (
    _LABEL_ATTEMPT,
    _LABEL_INSTALL,
    Paper58DockerProvisionRefused,
)


@pytest.fixture
def lab(tmp_path, monkeypatch):
    install_id = "a" * 32
    project = f"ctcc-analysis-{install_id}"
    checked = {
        "installation_id": install_id,
        "project_name": project,
        "host_port": 8100,
        "source_commit": "b" * 40,
        "source_tree": "c" * 40,
        "source_manifest_sha256": "d" * 64,
    }
    image = "sha256:" + "7" * 64
    previous, current = "e" * 64, "f" * 64
    worker = f"{project}-tls-renewal"
    volume_names = (
        f"{project}-postgres-data",
        f"{project}-postgres-tls",
        f"{project}-paper-profile",
        f"{project}_redis_data",
    )
    state = SimpleNamespace(
        attempt_mismatch=False,
        replaced=False,
        attached="",
        prior=None,
        wrong_ca=False,
        previous_status="PAPER_TLS_EXPIRED",
        calls=[],
        writes=[],
        reads=[],
    )

    class Docker:
        def call(self, stage, *args):
            state.calls.append(args)
            if args[:2] == ("volume", "ls"):
                return volume_names[-1]
            if args[:2] == ("container", "ls"):
                if args[-1] == f"name=^/{worker}$":
                    return state.prior["Id"] if state.prior else ""
                return "attached" if args[-1] == state.attached else ""
            assert args == ("container", "rm", state.prior["Id"])
            state.prior = None
            return ""

        def inspect(self, stage, kind, name):
            if kind == "image":
                assert name == f"{project}:dddddddddddd"
                return {
                    "Id": image,
                    "Os": "linux",
                    "Architecture": "amd64",
                    "Config": {
                        "User": "ctcc",
                        "Labels": {
                            "org.opencontainers.image.revision": checked[
                                "source_commit"
                            ],
                            "org.ctcc.source.tree": checked["source_tree"],
                        },
                    },
                }
            assert kind == "volume" and name in volume_names
            labels = {_LABEL_INSTALL: install_id, _LABEL_ATTEMPT: "1" * 32}
            if name.endswith("-paper-profile") and state.attempt_mismatch:
                labels[_LABEL_ATTEMPT] = "2" * 32
            if name == volume_names[-1]:
                labels = {
                    "com.docker.compose.project": project,
                    "com.docker.compose.volume": "redis_data",
                }
            return {
                "Name": name,
                "Scope": "local",
                "Driver": "local",
                "Options": None,
                "CreatedAt": "changed"
                if state.replaced and state.writes and name == volume_names[0]
                else "original",
                "Labels": labels,
            }

        def task(self, stage, name, *args):
            assert name == worker
            state.writes.append(args)
            return {
                "status": "PAPER_TLS_RENEWED",
                "previous_ca_sha256": previous,
                "ca_sha256": current,
            }

        def owned(self, stage, kind, identity):
            assert kind == "container" and identity == state.prior["Id"]
            return deepcopy(state.prior)

        def stopped(self, stage, identity):
            observed = self.owned(stage, "container", identity)
            if observed["State"]["Running"]:
                raise Paper58DockerProvisionRefused(stage)

    def inspect_tls(root):
        assert root == tmp_path
        rotated = bool(state.writes)
        state.reads.append(rotated)
        return {
            "status": "PAPER_TLS_CURRENT" if rotated else state.previous_status,
            "ca_sha256": current if rotated and not state.wrong_ca else previous,
            "server_sha256": "0" * 64,
            "server_not_after": "2027-12-22T01:02:03Z",
        }

    def docker(root, verified, labels):
        assert root == tmp_path and verified == checked
        assert labels == {
            _LABEL_INSTALL: install_id,
            renewal._WORK_LABEL: checked["source_manifest_sha256"],
        }
        return Docker()

    for module in (installer, renewal):
        monkeypatch.setattr(
            module, "verify", lambda path: checked if path == tmp_path else {}
        )
    monkeypatch.setattr(renewal, "_Docker", docker)
    monkeypatch.setattr(renewal, "inspect_tls", inspect_tls)
    return SimpleNamespace(
        root=tmp_path,
        checked=checked,
        state=state,
        project=project,
        worker=worker,
        image=image,
        old=previous,
        new=current,
    )


def test_renewal_uses_only_two_isolated_mounts_and_fresh_inspection(lab, capsys):
    assert installer.main(["--renew-tls", str(lab.root)]) == 0
    receipt = json.loads(capsys.readouterr().out)
    assert receipt == {
        "schema": "ctcc.paper58.docker_tls_renewal.v1",
        "status": "PAPER_TLS_RENEWED",
        "previous_ca_sha256": lab.old,
        "ca_sha256": lab.new,
        "source_commit": lab.checked["source_commit"],
        "server_sha256": "0" * 64,
        "server_not_after": "2027-12-22T01:02:03Z",
        "durable_volume_identities_preserved": True,
        "execution_authority": False,
    }
    assert lab.state.reads == [False, True]
    (args,) = lab.state.writes
    assert args[:5] == ("--user", "0:0", "--network", "none", "--read-only")
    assert "--env-file" not in args
    assert [args[i + 1] for i, arg in enumerate(args) if arg == "--mount"] == [
        f"type=volume,source={lab.project}-postgres-tls,target=/run/ctcc-postgres-tls,volume-nocopy",
        f"type=volume,source={lab.project}-paper-profile,target=/run/ctcc-paper-profile,volume-nocopy",
    ]
    assert args[-7:] == (
        lab.image,
        "-B",
        "-m",
        "scripts.renew_paper58_container_tls_v1",
        "renew",
        lab.checked["source_manifest_sha256"],
        lab.checked["installation_id"],
    )
    assert not any(call[:2] == ("volume", "rm") for call in lab.state.calls)


@pytest.mark.parametrize("foreign", [False, True])
def test_renewal_refuses_project_and_foreign_attachments(lab, foreign):
    lab.state.attached = (
        f"volume={lab.project}-postgres-tls"
        if foreign
        else f"label=com.docker.compose.project={lab.project}"
    )
    with pytest.raises(
        Paper58DockerProvisionRefused, match="renew_tls_project_not_detached"
    ):
        renewal.renew_tls(lab.root, lab.checked, resume=False)
    assert not lab.state.writes and not lab.state.reads


@pytest.mark.parametrize(
    ("fault", "value", "error", "writes"),
    [
        ("attempt_mismatch", True, "renew_tls_volume_identity", 0),
        ("previous_status", "PAPER_TLS_NOT_YET_VALID", "renew_tls_previous_chain", 0),
        ("wrong_ca", True, "renew_tls_independent_readback", 1),
        ("replaced", True, "renew_tls_volume_changed", 1),
    ],
)
def test_renewal_does_not_certify_an_uncertain_state(lab, fault, value, error, writes):
    setattr(lab.state, fault, value)
    with pytest.raises(Paper58DockerProvisionRefused, match=error):
        renewal.renew_tls(lab.root, lab.checked, resume=False)
    assert len(lab.state.writes) == writes


@pytest.mark.parametrize("running", [False, True])
def test_explicit_resume_only_clears_the_exact_exited_maintenance_worker(
    lab, capsys, running
):
    identity = "9" * 64
    lab.state.prior = {
        "Name": "/" + lab.worker,
        "Id": identity,
        "Image": lab.image,
        "State": {"Running": running},
        "HostConfig": {"NetworkMode": "none"},
        "Config": {
            "Entrypoint": ["python"],
            "Cmd": list(renewal._worker_args("renew", lab.checked)),
        },
        "Mounts": [
            {
                "Type": "volume",
                "RW": True,
                "Name": f"{lab.project}-{role}",
                "Destination": f"/run/ctcc-{role}",
            }
            for role in ("postgres-tls", "paper-profile")
        ],
    }
    assert installer.main(["--resume-tls-renewal", str(lab.root)]) == int(running)
    receipt = json.loads(capsys.readouterr().out)
    if running:
        assert receipt == {
            "status": "REFUSED",
            "code": "renew_tls_prior_worker_unsettled",
        }
        assert not lab.state.writes and lab.state.prior
    else:
        assert receipt["status"] == "PAPER_TLS_RENEWED"
        assert lab.state.reads == [True]
        assert lab.state.writes[0][-3] == "resume"
        assert ("container", "rm", identity) in lab.state.calls
        assert lab.state.prior is None
