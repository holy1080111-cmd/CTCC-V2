"""Paper package/profile composition with synthetic secret files and no SQL."""

import json
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
import uvicorn
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.config import windows_tool_profile_0058_v1 as private_profile
from app.core import owned_paper58_runtime_v1 as runtime
from app.database import native_pg_tls_v1 as tls
from scripts import configure_windows_tool_0058_v1 as wizard
from scripts import launch_windows_tool_0058_v1 as existing_launcher
from scripts import run_paper58_owned_v1 as paper

_IDENTITY = "a" * 64
_COMMIT = "b" * 40
_CA_DIGEST = "c" * 64
_OWNER_URL = "postgresql+asyncpg://paper_owner:synthetic1@paper.invalid:5432/paper_db"
_ACTOR_URL = "postgresql+asyncpg://paper_actor:synthetic2@paper.invalid:5432/paper_db"
_DATABASE_BINDING = {
    "system_sha256": "e" * 64,
    "database_oid": 16384,
    "owner_oid": 16385,
    "actor_oid": 16386,
}


@pytest.fixture
def configured(tmp_path, monkeypatch, capsys):
    release = tmp_path / "exact-release"
    source = release / "source"
    private_root = tmp_path / "synthetic-private-only"
    source.mkdir(parents=True)
    private_root.mkdir()
    ca = tmp_path / "synthetic-ca.crt"
    arrivals = []

    def verified(root, expected):
        assert (root, expected) == (release, _IDENTITY)
        arrivals.append("package")
        return {"source_commit": _COMMIT}

    def ca_verified(path, digest):
        assert (path, digest) == (ca, _CA_DIGEST)
        arrivals.append("ca")

    monkeypatch.setattr(wizard.package, "_SOURCE", source)
    monkeypatch.setattr(wizard.package, "verify", verified)
    monkeypatch.setattr(
        wizard.package,
        "verify_dependencies",
        lambda root: arrivals.append("dependencies"),
    )
    monkeypatch.setattr(
        paper, "__file__", str(source / "scripts/run_paper58_owned_v1.py")
    )
    monkeypatch.setattr(
        paper.sys, "executable", str(release / "runtime/Scripts/python.exe")
    )
    monkeypatch.setattr(paper.sys, "prefix", str(release / "runtime"))
    monkeypatch.setattr(wizard, "create_private_root", lambda: private_root)
    monkeypatch.setattr(private_profile, "_private", Path.read_bytes)
    monkeypatch.setattr(tls, "verified_native_pg_tls_context_v1", ca_verified)
    entered = iter((_OWNER_URL, _ACTOR_URL))
    monkeypatch.setattr(wizard, "_secret", lambda _: next(entered))
    monkeypatch.setattr(wizard, "_path", lambda _: ca)
    monkeypatch.setattr("builtins.input", lambda _: _CA_DIGEST.upper())

    def forbidden(*_args, **_kwargs):
        pytest.fail("configuration attempted a PostgreSQL connection")

    monkeypatch.setattr(runtime, "create_async_engine", forbidden)
    terminal = SimpleNamespace(isatty=lambda: True)
    with monkeypatch.context() as tty:
        tty.setattr(wizard.sys, "stdin", terminal)
        tty.setattr(wizard.sys, "stderr", terminal)
        profile = wizard.configure(release, _IDENTITY, "paper", 8131)
    assert arrivals == ["package", "dependencies", "ca"]
    secret_paths = {
        key: private_root / name for key, name in paper._SECRET_FILES.items()
    }
    saved = json.loads(profile.read_bytes())
    assert profile == private_root / paper._PROFILE_FILE
    assert set(saved) == paper._PROFILE_KEYS
    assert saved["secret_files_sha256"] == {
        key: paper.package.sha(path.read_bytes()) for key, path in secret_paths.items()
    }
    stdout = capsys.readouterr().out
    assert json.loads(stdout)["database_observed"] is False
    for path in secret_paths.values():
        value = path.read_bytes().decode()
        assert value not in stdout and value not in profile.read_text(encoding="utf-8")
    return release, profile, secret_paths, arrivals


@pytest.mark.parametrize(
    ("stop", "expected_exit"),
    (
        ("normal", 0),
        ("nominal_incomplete", 1),
        ("nominal_forced", 1),
        ("confirmed_interrupt", 0),
        ("incomplete_interrupt", 1),
    ),
)
def test_paper_check_and_launch_use_same_package_lock(
    configured, monkeypatch, capsys, stop, expected_exit
):
    release, profile, _, arrivals = configured
    held = []

    @contextmanager
    def lock(root):
        assert root == release and held == []
        held.append(root)
        try:
            yield
        finally:
            held.pop()

    monkeypatch.setattr(existing_launcher, "runtime_lock", lock)

    class Server:
        started = False
        should_exit = False
        force_exit = stop == "nominal_forced"
        servers = (SimpleNamespace(is_serving=lambda: False),)
        lifespan = SimpleNamespace(
            startup_failed=False,
            shutdown_failed=False,
            error_occurred=False,
            shutdown_event=SimpleNamespace(
                is_set=lambda: (
                    stop not in {"nominal_incomplete", "incomplete_interrupt"}
                )
            ),
        )

        def __init__(self, config):
            assert (config.host, config.port, config.workers, config.lifespan) == (
                "127.0.0.1",
                8131,
                1,
                "on",
            )
            assert config.proxy_headers is config.access_log is False

        def run(self):
            assert held == [release]
            arrivals.append("server")
            self.started = True
            if stop.endswith("_interrupt"):
                self.should_exit = True
                raise KeyboardInterrupt

    monkeypatch.setattr(uvicorn, "Server", Server)
    assert paper.main(["--profile", str(profile), "--check"]) == 0
    assert "server" not in arrivals and held == []
    check = json.loads(capsys.readouterr().out)
    assert check["dashboard_url"] == "http://127.0.0.1:8131/dashboard/local-analysis"
    assert check["source_commit"] == _COMMIT
    assert check["database_recovery_verified"] is check["execution_authority"] is False
    assert paper.main(["--profile", str(profile), "--serve"]) == expected_exit
    assert arrivals.count("server") == 1 and held == []
    if expected_exit:
        response = capsys.readouterr().out.splitlines()
        assert json.loads(response[-1]) == {
            "status": "REFUSED",
            "code": "paper58_launch_refused",
        }


@pytest.mark.parametrize(
    "fault",
    (
        None,
        "closed_actor",
        "invalidated_actor",
        "active_transaction",
        "earlier_unknown",
        "commit_unknown",
        "missing_checksum",
        "wrong_checksum",
        "actor_lost_after_commit",
    ),
)
async def test_owned_paper_shutdown_requires_same_actor_checkpoint_ack(
    monkeypatch, fault
):
    actor = SimpleNamespace(
        closed=fault == "closed_actor",
        invalidated=fault == "invalidated_actor",
        in_transaction=lambda: fault == "active_transaction",
    )
    repository = runtime.PersistenceRepository(async_sessionmaker(bind=actor))
    service = runtime.PaperExecutionService(runtime.PaperBroker(), repository)
    expected = runtime.state_checksum(service.state())
    recovery = runtime.RecoveryStatus(
        persistence_enabled=True, initialized=True, recovered=True
    )
    owned = runtime.OwnedPaper58Runtime(service, recovery, actor)
    if fault == "earlier_unknown":
        monkeypatch.setattr(service, "_persistence_outcome_unknown", True)

    async def commit(state, *, action, mark_committing, **_details):
        assert repository.session_factory.kw["bind"] is actor
        assert action == "paper_state_shutdown_checkpoint"
        assert runtime.state_checksum(state) == expected
        mark_committing()
        if fault == "commit_unknown":
            raise RuntimeError("synthetic private database failure")
        if fault == "actor_lost_after_commit":
            actor.invalidated = True
        if fault == "missing_checksum":
            return None
        if fault == "wrong_checksum":
            return "0" * 64
        return expected

    save = AsyncMock(side_effect=commit)
    monkeypatch.setattr(repository, "_save_paper_state", save)
    if fault is None:
        await owned.persist_shutdown_checkpoint()
    else:
        with pytest.raises(
            runtime.Paper58RuntimeRefused,
            match="^paper58_runtime_shutdown_checkpoint_refused$",
        ) as refused:
            await owned.persist_shutdown_checkpoint()
        assert refused.value.__cause__ is None
    if fault in {
        "closed_actor",
        "invalidated_actor",
        "active_transaction",
        "earlier_unknown",
    }:
        save.assert_not_awaited()
    else:
        save.assert_awaited_once()
    if fault == "commit_unknown":
        assert await service.persist_now("another_checkpoint") is None
        save.assert_awaited_once()


@pytest.mark.parametrize("fault", ("content", "profile_pointer"))
def test_paper_refuses_secret_file_drift(configured, fault):
    _, profile, secret_paths, _ = configured
    if fault == "content":
        secret_paths["actor_database_url_file"].write_bytes(
            b"substituted synthetic actor"
        )
    else:
        mutated = json.loads(profile.read_bytes())
        mutated["actor_database_url_file"] = mutated["owner_database_url_file"]
        profile.write_bytes(paper.package.canonical(mutated))
    with pytest.raises(paper.package.WindowsToolRefused):
        paper.build_verified_app(profile)


@pytest.fixture
def inherited_profile(configured, tmp_path):
    release, original, secret_paths, _ = configured
    legacy = json.loads(original.read_bytes())
    legacy["package_root"] = str(tmp_path / "previous-installed-release")
    legacy["package_identity_sha256"] = "f" * 64
    original.write_bytes(paper.package.canonical(legacy))
    directory = tmp_path / "synthetic-inherited-only"
    directory.mkdir()
    profile = directory / paper._INHERITED_PROFILE_FILE
    value = {
        "schema": paper._INHERITED_SCHEMA,
        "package_root": str(release),
        "package_identity_sha256": _IDENTITY,
        "original_profile": str(original),
        "original_profile_sha256": paper.package.sha(original.read_bytes()),
        "database_binding": dict(_DATABASE_BINDING),
    }
    assert set(value) == paper._INHERITED_PROFILE_KEYS
    profile.write_bytes(paper.package.canonical(value))
    return profile, original, secret_paths, value


def test_paper_inherited_profile_retains_original_inputs_and_exact_database_binding(
    inherited_profile, monkeypatch
):
    from app.api import paper58_owned_http_v1 as http

    profile, original, secret_paths, _ = inherited_profile
    legacy = json.loads(original.read_bytes())
    original_bytes = {
        path: path.read_bytes() for path in (original, *secret_paths.values())
    }
    expected_app = object()

    def build(**values):
        assert values == {
            "owner_database_url": _OWNER_URL,
            "actor_database_url": _ACTOR_URL,
            "ca_file": Path(legacy["ca_file"]),
            "ca_sha256": _CA_DIGEST,
            "token": secret_paths["api_token_file"].read_text(encoding="utf-8"),
            "port": legacy["port"],
            "expected_database": runtime.Paper58DatabaseBinding(**_DATABASE_BINDING),
        }
        return expected_app

    monkeypatch.setattr(http, "build_owned_paper58_app_v1", build)
    assert paper.build_verified_app(profile) == (expected_app, _COMMIT, 8131)
    assert list(profile.parent.iterdir()) == [profile]
    assert {path: path.read_bytes() for path in original_bytes} == original_bytes


@pytest.mark.parametrize("fault", ("original_hash", "original_schema", "secret"))
def test_paper_inherited_profile_refuses_invalid_original(inherited_profile, fault):
    profile, original, secret_paths, value = inherited_profile
    if fault == "original_hash":
        original.write_bytes(original.read_bytes() + b"\n")
    elif fault == "original_schema":
        legacy = json.loads(original.read_bytes())
        legacy["schema"] = paper._INHERITED_SCHEMA
        original.write_bytes(paper.package.canonical(legacy))
        value["original_profile_sha256"] = paper.package.sha(original.read_bytes())
        profile.write_bytes(paper.package.canonical(value))
    else:
        secret_paths["api_token_file"].write_bytes(
            b"different synthetic installation token"
        )
    with pytest.raises(paper.package.WindowsToolRefused):
        paper.build_verified_app(profile)


@pytest.mark.parametrize(
    "binding",
    (
        None,
        {**_DATABASE_BINDING, "unreviewed": True},
        {**_DATABASE_BINDING, "system_sha256": "E" * 64},
        {**_DATABASE_BINDING, "actor_oid": True},
        {**_DATABASE_BINDING, "owner_oid": 10},
        {**_DATABASE_BINDING, "actor_oid": _DATABASE_BINDING["owner_oid"]},
    ),
)
def test_paper_inherited_profile_refuses_invalid_database_binding(
    inherited_profile, binding
):
    profile, _, _, value = inherited_profile
    profile.write_bytes(paper.package.canonical({**value, "database_binding": binding}))
    with pytest.raises(
        (paper.package.WindowsToolRefused, runtime.Paper58RuntimeRefused)
    ):
        paper.build_verified_app(profile)


@pytest.mark.parametrize("changed", ("original", "inherited"))
def test_paper_inherited_profile_refuses_either_profile_drift_during_preflight(
    inherited_profile, changed, monkeypatch
):
    profile, original, _, _ = inherited_profile
    path = original if changed == "original" else profile
    before = paper._require_pg_inputs

    def change(*args):
        before(*args)
        path.write_bytes(path.read_bytes() + b"\n")

    monkeypatch.setattr(paper, "_require_pg_inputs", change)
    with pytest.raises(paper.package.WindowsToolRefused):
        paper.build_verified_app(profile)


@pytest.mark.parametrize(
    "name",
    (
        "OKX_LIVE_API_KEY",
        "OKX_DEMO_EXPECTED_UID",
        "CTCC_NATIVE_LIVE_RUNTIME_CONFIG_FILE",
    ),
)
def test_paper_route_refuses_inherited_venue_settings_before_profile_read(
    monkeypatch, name
):
    monkeypatch.setenv(name, "synthetic_ambient_value")
    with pytest.raises(paper.package.WindowsToolRefused):
        paper.build_verified_app(Path("profile-not-opened"))
