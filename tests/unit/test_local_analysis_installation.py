"""Offline contract tests for a local-only, no-exchange installation."""

from __future__ import annotations

import ast
import json
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest
import yaml

from app.config.settings import Settings
from scripts import prepare_local_analysis_installation as installer


def _fixture_install(monkeypatch: pytest.MonkeyPatch, root: Path) -> None:
    root.mkdir()
    template = installer._TEMPLATE.read_bytes()
    monkeypatch.setattr(
        installer,
        "_source_identity",
        lambda: ("a" * 64, template, "b" * 40, "c" * 40),
    )
    monkeypatch.setattr(installer.private_dir, "create_private_work", lambda: root)

    def checked_root(candidate: Path) -> None:
        assert candidate == root
        assert candidate.is_dir()
        assert installer.private_dir.LEAF.fullmatch(candidate.name)

    monkeypatch.setattr(installer, "_checked_root", checked_root)


@pytest.mark.parametrize("case", ["approved", "changed", "missing", "renewal_pending"])
def test_postgres_startup_uses_only_the_approved_policy(tmp_path: Path, case: str):
    shell = shutil.which("sh")
    if shell is None:
        pytest.skip("The Compose launcher requires a POSIX shell.")
    worker = (
        installer._TEMPLATE.parents[1]
        / "scripts"
        / "paper58_container_provision_worker_v1.py"
    )
    (approved,) = (
        ast.literal_eval(statement.value)
        for statement in ast.parse(worker.read_text(encoding="utf-8")).body
        if isinstance(statement, ast.Assign)
        and [target.id for target in statement.targets if isinstance(target, ast.Name)]
        == ["_HBA"]
    )
    source = tmp_path / "provisioned.conf"
    policy = tmp_path / "private.conf"
    pending = tmp_path / ".paper58-tls-next"
    if case == "renewal_pending":
        pending.mkdir()
    if case != "missing":
        source.write_bytes(approved + b"# changed\n" if case == "changed" else approved)
    template = yaml.safe_load(installer._TEMPLATE.read_bytes())
    startup = template["services"]["postgres"]["entrypoint"][2]
    startup = (
        startup.replace("$$", "$")
        .replace(
            "/run/ctcc-postgres-tls/.paper58-tls-next", shlex.quote(pending.as_posix())
        )
        .replace("/run/ctcc-postgres-tls/pg_hba.conf", shlex.quote(source.as_posix()))
        .replace(
            "/run/ctcc-postgres-policy/pg_hba.conf", shlex.quote(policy.as_posix())
        )
        .replace("exec postgres ", "exec printf 'started: %s\\n' ")
    )
    result = subprocess.run(
        (shell, "-ceu", startup, "ctcc-postgres", "-D", "data path"),
        capture_output=True,
        check=False,
        timeout=10,
        text=True,
    )
    if case == "approved":
        assert result.returncode == 0
        assert result.stdout == "started: -D\nstarted: data path\n"
        assert result.stderr == ""
        assert policy.read_bytes() == approved
    elif case == "renewal_pending":
        assert result.returncode == 1
        assert result.stdout == ""
        assert result.stderr == "CTCC_POSTGRES_TLS_MAINTENANCE_PENDING\n"
        assert not policy.exists()
    else:
        assert result.returncode == 1
        assert result.stdout == ""
        assert result.stderr == "CTCC_POSTGRES_AUTH_POLICY_REFUSED\n"


def test_rendered_compose_is_local_analysis_only(monkeypatch, tmp_path: Path) -> None:
    root = tmp_path / ("ctcc-analysis-" + "1" * 32)
    _fixture_install(monkeypatch, root)
    result = installer.prepare(host_port=18100)

    assert result["status"] == "CONFIGURATION_VERIFIED_STARTUP_UNACCEPTED"
    assert result["schema"] == "ctcc.local_analysis.installation_check.v2"
    assert result["source_commit"] == "b" * 40
    assert result["source_tree"] == "c" * 40
    assert result["source_manifest_sha256"] == "a" * 64
    assert result["host_port"] == 18100
    assert result["project_name"] == "ctcc-analysis-" + "1" * 32
    assert result["docker_started"] is False
    assert result["trading_enabled"] is False
    assert {path.name for path in root.iterdir()} == installer._MEMBERS
    assert not (root / "database_url").exists()
    compose_raw = (root / "compose.yaml").read_bytes()
    compose = yaml.safe_load(compose_raw)
    assert compose["name"] == "ctcc-analysis-" + "1" * 32
    services = compose["services"]
    assert set(services) == {"api", "ingress", "postgres", "redis"}
    api = services["api"]
    for name in ("api", "postgres", "redis"):
        assert "ports" not in services[name]
        assert services[name]["networks"] == ["analysis_internal"]
    assert api["volumes"] == [
        "analysis_socket:/run/ctcc-analysis",
        "paper_profile:/run/ctcc-paper-profile:ro",
    ]
    assert not ({"entrypoint", "command", "secrets"} & api.keys())
    assert api["read_only"] is True
    assert api["tmpfs"] == ["/tmp:rw,nodev,nosuid,mode=1777"]
    assert api["environment"]["CTCC_CONTAINER_MODE_V1"] == "persistent_paper"
    assert api["environment"]["CTCC_PAPER_PUBLIC_PORT"] == "18100"
    assert compose["networks"]["analysis_internal"]["internal"] is True
    assert compose["networks"]["analysis_ingress"] == {"driver": "bridge"}
    ingress = services["ingress"]
    assert ingress["image"] == api["image"]
    assert ingress["ports"] == ["127.0.0.1:18100:8000"]
    assert ingress["networks"] == ["analysis_ingress"]
    assert ingress["volumes"] == ["analysis_socket:/run/ctcc-analysis:ro"]
    assert ingress["entrypoint"] == [
        "python",
        "-B",
        "-m",
        "scripts.local_analysis_ingress",
    ]
    assert ingress["command"] == []
    assert ingress["read_only"] is True
    assert ingress["cap_drop"] == ["ALL"]
    assert ingress["security_opt"] == ["no-new-privileges:true"]
    assert not ({"environment", "secrets", "env_file"} & ingress.keys())
    assert api["environment"]["TRADING_MODE"] == "analysis_only"
    assert api["environment"]["CTCC_NATIVE_ONLY_LIFESPAN_V1"] == "false"
    assert api["environment"]["PAPER_PERSISTENCE_ENABLED"] == "true"
    assert api["build"]["args"] == {
        "CTCC_SOURCE_COMMIT": "b" * 40,
        "CTCC_SOURCE_TREE": "c" * 40,
    }
    for name in (
        "AUTO_TRADE",
        "LIVE_TRADING",
        "OKX_DEMO_ENABLED",
        "OKX_DEMO_ALLOW_ORDER_WRITES",
        "OKX_DEMO_AUTO_EXECUTION",
        "OKX_LIVE_ENABLED",
        "OKX_LIVE_ALLOW_ORDER_WRITES",
        "OKX_LIVE_AUTO_EXECUTION",
        "OKX_WS_ENABLED",
        "PAPER_AUTO_EXECUTION",
        "NOTION_OUTBOX_ENABLED",
        "SUBMISSION_OUTBOX_ENABLED",
    ):
        assert api["environment"][name] == "false"
    assert "env_file" not in api
    assert (root / "compose.env").read_bytes() == b""
    assert "API_TOKEN" not in api["environment"]
    assert "DATABASE_URL" not in api["environment"]
    assert "__" not in compose_raw.decode()
    assert "${" not in compose_raw.decode()
    assert b"postgresql+asyncpg://ctcc:" not in compose_raw
    assert (root / "api_token").read_bytes() not in compose_raw
    assert (root / "postgres_password").read_bytes() not in compose_raw
    assert "database_url" not in compose_raw.decode()
    assert "api_token" not in compose_raw.decode()
    assert compose["secrets"] == {
        "analysis_postgres_password": {"file": (root / "postgres_password").as_posix()}
    }
    postgres = services["postgres"]
    assert postgres["image"].startswith("postgres:17-alpine@sha256:")
    assert postgres["user"] == "postgres"
    shell, flags, _launcher, argument_zero = postgres["entrypoint"]
    assert (shell, flags, argument_zero) == ("/bin/sh", "-ceu", "ctcc-postgres")
    assert postgres["command"] == [
        "-D",
        "/var/lib/postgresql/data",
        "-c",
        "listen_addresses=*",
        "-c",
        "port=5432",
        "-c",
        "ssl=on",
        "-c",
        "ssl_cert_file=/run/ctcc-postgres-tls/server.pem",
        "-c",
        "ssl_key_file=/run/ctcc-postgres-tls/server.key",
        "-c",
        "hba_file=/run/ctcc-postgres-policy/pg_hba.conf",
        "-c",
        "password_encryption=scram-sha-256",
        "-c",
        "unix_socket_directories=",
    ]
    assert postgres["secrets"] == ["analysis_postgres_password"]
    shell, healthcheck = postgres["healthcheck"]["test"]
    assert shell == "CMD-SHELL"
    healthcheck_args = shlex.split(healthcheck)
    assert healthcheck_args[healthcheck_args.index("-d") + 1].split() == [
        "host=postgres",
        "hostaddr=127.0.0.1",
        "port=5432",
        "dbname=ctcc",
        "user=ctcc",
        "sslmode=verify-full",
        "sslrootcert=/run/ctcc-postgres-tls/ca.pem",
        "gssencmode=disable",
    ]
    assert healthcheck.endswith(" -c 'SELECT 1') && test \"$$result\" = 1")
    assert "PGSSLMODE=" not in healthcheck
    assert postgres["volumes"] == [
        "postgres_data:/var/lib/postgresql/data",
        "postgres_tls:/run/ctcc-postgres-tls:ro",
    ]
    assert postgres["tmpfs"] == [
        "/run/ctcc-postgres-policy:rw,noexec,nosuid,nodev,size=64k,uid=70,gid=70,mode=0700"
    ]
    assert services["redis"]["image"].startswith("redis:8-alpine@sha256:")
    project = result["project_name"]
    assert compose["volumes"] == {
        "analysis_socket": None,
        "postgres_data": {"external": True, "name": f"{project}-postgres-data"},
        "postgres_tls": {"external": True, "name": f"{project}-postgres-tls"},
        "paper_profile": {"external": True, "name": f"{project}-paper-profile"},
        "redis_data": None,
    }
    for name, value in api["environment"].items():
        monkeypatch.setenv(name, str(value))
    settings = Settings(
        _env_file=None, api_token=(root / "api_token").read_text(encoding="ascii")
    )
    assert settings.trading_mode == "analysis_only"
    assert settings.api_token_is_safe
    assert not settings.okx_demo_enabled and not settings.okx_live_enabled
    assert installer.verify(root) == result


def test_provision_requires_explicit_operation_and_verified_installation(
    monkeypatch, tmp_path: Path, capsys
) -> None:
    from scripts.provision_paper58_docker_v1 import Paper58DockerProvisionRefused

    root = tmp_path / ("ctcc-analysis-" + "6" * 32)
    _fixture_install(monkeypatch, root)
    calls = []
    report = {"status": "PROVISIONED_FIXTURE", "execution_authority": False}

    def provision_fresh(installation, verified):
        calls.append((installation, verified))
        return report

    broker = ModuleType("scripts.provision_paper58_docker_v1")
    broker.provision_fresh = provision_fresh
    broker.Paper58DockerProvisionRefused = Paper58DockerProvisionRefused
    monkeypatch.setitem(sys.modules, broker.__name__, broker)

    assert installer.main(["--prepare", "--host-port", "18103"]) == 0
    verified = json.loads(capsys.readouterr().out)
    assert installer.main(["--check", str(root)]) == 0
    assert json.loads(capsys.readouterr().out) == verified
    assert calls == []

    assert installer.main(["--provision-fresh", str(root)]) == 0
    assert json.loads(capsys.readouterr().out) == report
    assert calls == [(root, verified)]

    with (root / "compose.yaml").open("ab") as handle:
        handle.write(b"\n")
    assert installer.main(["--provision-fresh", str(root)]) == 1
    assert json.loads(capsys.readouterr().out) == {
        "status": "REFUSED",
        "code": "local_analysis_installation_refused",
    }
    assert calls == [(root, verified)]


def test_recheck_refuses_secret_or_compose_tamper(monkeypatch, tmp_path: Path) -> None:
    root = tmp_path / ("ctcc-analysis-" + "2" * 32)
    _fixture_install(monkeypatch, root)
    installer.prepare()
    with (root / "api_token").open("ab") as handle:
        handle.write(b"x")
    with pytest.raises(installer.LocalAnalysisInstallRefusal):
        installer.verify(root)

    root2 = tmp_path / ("ctcc-analysis-" + "3" * 32)
    _fixture_install(monkeypatch, root2)
    installer.prepare()
    with (root2 / "compose.yaml").open("ab") as handle:
        handle.write(b"\n")
    with pytest.raises(installer.LocalAnalysisInstallRefusal):
        installer.verify(root2)


def test_recheck_refuses_extra_member_and_reinstall_clobber(
    monkeypatch, tmp_path: Path
) -> None:
    root = tmp_path / ("ctcc-analysis-" + "4" * 32)
    _fixture_install(monkeypatch, root)
    installer.prepare()
    with pytest.raises(FileExistsError):
        installer.prepare()
    (root / "unexpected.txt").write_text("unreviewed", encoding="utf-8")
    with pytest.raises(installer.LocalAnalysisInstallRefusal):
        installer.verify(root)


def test_metadata_contains_hashes_and_no_secrets(monkeypatch, tmp_path: Path) -> None:
    root = tmp_path / ("ctcc-analysis-" + "5" * 32)
    _fixture_install(monkeypatch, root)
    installer.prepare()
    metadata = json.loads((root / "installation.json").read_bytes())
    assert metadata["schema"] == "ctcc.local_analysis.installation.v2"
    assert metadata["source_manifest_sha256"] == "a" * 64
    assert metadata["source_commit"] == "b" * 40
    assert metadata["source_tree"] == "c" * 40
    assert metadata["secret_sha256"].keys() == set(installer._SECRET_NAMES)
    raw = (root / "installation.json").read_bytes()
    for name in installer._SECRET_NAMES:
        assert (root / name).read_bytes() not in raw
    assert metadata["exchange_credentials_present"] is False
    assert metadata["trading_enabled"] is False
