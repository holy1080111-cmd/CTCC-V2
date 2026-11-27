"""Offline TLS inspection admission tests with no Docker or credential reads."""

import ast
import inspect
import json
import ssl
from datetime import UTC, datetime

import pytest

from scripts import inspect_paper58_docker_tls_v1 as tls
from scripts import prepare_local_analysis_installation as installer
from scripts.provision_paper58_docker_v1 import Paper58DockerProvisionRefused
from tests.unit.test_local_analysis_installation import _fixture_install

_CERTIFICATES = {
    "ca_sha256": "a" * 64,
    "server_sha256": "b" * 64,
    "ca_not_before": "2026-11-27T08:00:00Z",
    "ca_not_after": "2027-12-29T08:00:00Z",
    "server_not_before": "2026-11-27T08:00:01Z",
    "server_not_after": "2027-11-27T08:00:01Z",
}


@pytest.mark.parametrize(
    ("timestamp", "status", "exit_code"),
    [
        ("2026-11-27T08:00:00Z", "PAPER_TLS_NOT_YET_VALID", 1),
        ("2026-11-27T08:00:01Z", "PAPER_TLS_CURRENT", 0),
        ("2027-11-27T08:00:00Z", "PAPER_TLS_CURRENT", 0),
        ("2027-11-27T08:00:01Z", "PAPER_TLS_EXPIRED", 1),
    ],
)
def test_cli_verdict_preserves_certificate_boundaries(
    monkeypatch, capsys, timestamp, status, exit_code
):
    observed, certificates = tls._checked_observation(
        _CERTIFICATES, datetime.fromisoformat(timestamp)
    )
    assert observed == status
    monkeypatch.setattr(
        tls, "inspect_tls", lambda *_args: {"status": observed, **certificates}
    )
    assert tls.main(["example-installation"]) == exit_code
    assert json.loads(capsys.readouterr().out) == {"status": status, **_CERTIFICATES}


@pytest.mark.parametrize(
    ("changed", "value"),
    [
        ("ca_sha256", "short"),
        ("server_not_after", "2028-11-27T08:00:01Z"),
        ("unexpected", "value"),
    ],
)
def test_malformed_or_unrelated_native_observation_is_refused(changed, value):
    with pytest.raises(
        Paper58DockerProvisionRefused, match="paper58_tls_probe_refused"
    ):
        tls._checked_observation({**_CERTIFICATES, changed: value}, datetime.now(UTC))


def test_deployment_admission_uses_exact_compose_without_opening_secrets(
    tmp_path, monkeypatch
):
    root = tmp_path / ("ctcc-analysis-" + "a" * 32)
    _fixture_install(monkeypatch, root)
    prepared = installer.prepare(host_port=18105)
    original = installer._read_regular

    def public_read(path, maximum):
        assert path.name not in installer._SECRET_NAMES
        return original(path, maximum)

    monkeypatch.setattr(installer, "_read_regular", public_read)
    scope = tls._check_installation(root, None)
    assert scope["project_name"] == prepared["project_name"]
    assert scope["source_manifest_sha256"] == prepared["source_manifest_sha256"]
    with pytest.raises(
        Paper58DockerProvisionRefused, match="paper58_tls_installation_refused"
    ):
        tls._check_installation(root, tmp_path)
    (root / "compose.yaml").write_bytes(b"changed")
    with pytest.raises(
        Paper58DockerProvisionRefused, match="paper58_tls_installation_refused"
    ):
        tls._check_installation(root, None)


@pytest.mark.parametrize("attempt_matches", [True, False])
def test_legacy_probe_only_mounts_attempt_paired_certificates_and_profile(
    tmp_path, monkeypatch, attempt_matches
):
    project = "ctcc-analysis-" + "1" * 32
    scope = {
        "installation_id": "1" * 32,
        "project_name": project,
        "source_commit": tls._LEGACY_SOURCE[0],
        "source_tree": tls._LEGACY_SOURCE[1],
        "source_manifest_sha256": tls._LEGACY_SOURCE[2],
        "host_port": 18105,
    }
    tasks = []

    class Docker:
        def task(self, *arguments):
            tasks.append(arguments)
            return dict(_CERTIFICATES)

    def volume(_docker, name, labels):
        assert labels == {tls._LABEL_INSTALL: scope["installation_id"]}
        assert name in (project + "-postgres-tls", project + "-paper-profile")
        attempt = (
            "2" * 32 if attempt_matches or name.endswith("-postgres-tls") else "3" * 32
        )
        return {"Name": name, "Labels": {**labels, tls._LABEL_ATTEMPT: attempt}}

    monkeypatch.setattr(tls, "_check_installation", lambda *_args: scope)
    monkeypatch.setattr(tls, "_Docker", lambda *_args: Docker())
    monkeypatch.setattr(tls, "_volume", volume)
    monkeypatch.setattr(tls, "_image_id", lambda *_args: tls._LEGACY_IMAGE)
    if not attempt_matches:
        with pytest.raises(
            Paper58DockerProvisionRefused, match="paper58_tls_probe_refused"
        ):
            tls.inspect_tls(tmp_path, tmp_path / "stable-source")
        assert tasks == []
        return
    observation = tls.inspect_tls(tmp_path, tmp_path / "stable-source")
    assert observation["source_commit"] == tls._LEGACY_SOURCE[0]
    assert observation["execution_authority"] is False
    (task,) = tasks
    assert task[2:9] == (
        "--network",
        "none",
        "--read-only",
        "--cap-drop",
        "ALL",
        "--pids-limit",
        "24",
    )
    assert [task[i + 1] for i, value in enumerate(task) if value == "--mount"] == [
        f"type=volume,source={project}-postgres-tls,target=/run/ctcc-postgres-tls,volume-nocopy,readonly",
        f"type=volume,source={project}-paper-profile,target=/run/ctcc-paper-profile,volume-nocopy,readonly",
    ]
    assert task[-8:-3] == ("--entrypoint", "python", tls._LEGACY_IMAGE, "-B", "-c")
    assert task[-2:] == (scope["source_manifest_sha256"], "18105")
    compile(task[-3], "<fixed-container-source>", "exec")


def test_embedded_native_date_parser_reads_real_openssl_field_spelling():
    procedure = ast.parse(inspect.getsource(tls._native_probe)).body[0]
    (dates,) = [
        step
        for step in procedure.body
        if isinstance(step, ast.FunctionDef) and step.name == "dates"
    ]
    namespace = {
        "openssl": lambda *_args, **_kwargs: (
            "notBefore=Nov 27 08:00:01 2026 GMT\nnotAfter=Nov 27 08:00:01 2027 GMT\n"
        ),
        "ssl": ssl,
        "datetime": datetime,
        "UTC": UTC,
        "_need": installer._need,
    }
    exec(  # noqa: S102 -- Only the pure embedded date parser.
        compile(ast.Module(body=[dates], type_ignores=[]), "<tls-dates>", "exec"),
        namespace,
    )
    assert namespace["dates"](b"fixture") == (
        "2026-11-27T08:00:01Z",
        "2027-11-27T08:00:01Z",
    )
