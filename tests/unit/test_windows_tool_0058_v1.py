"""Synthetic package/configuration tests, no DB, exchange, Arm or services."""

import asyncio
import io
import json
import os
import signal
import subprocess
import sys
import threading
import zipfile
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import uvicorn

from app.config import settings as configuration
from app.config import windows_tool_profile_0058_v1 as profile
from scripts import check_okx_demo_connection as demo_connection
from scripts import configure_windows_tool_0058_v1 as wizard
from scripts import launch_windows_tool_0058_v1 as launcher
from scripts import manifest
from scripts import run_native_retrospective_notion_outbox_0063_v1 as report_tool
from scripts import windows_tool_0058_v1 as tool

ROOT = Path(__file__).resolve().parents[2]


def _interrupted_foreground_server(**overrides):
    shutdown_event = threading.Event()
    shutdown_event.set()
    server = SimpleNamespace(
        run=Mock(side_effect=KeyboardInterrupt),
        started=True,
        should_exit=True,
        force_exit=False,
        servers=[SimpleNamespace(is_serving=lambda: False)],
        lifespan=SimpleNamespace(
            startup_failed=False,
            shutdown_failed=False,
            error_occurred=False,
            shutdown_event=shutdown_event,
        ),
    )
    vars(server).update(overrides)
    return server


@pytest.mark.parametrize("require_lifespan", [False, True], ids=["analysis", "managed"])
def test_foreground_interrupt_is_silent_after_confirmed_shutdown(
    require_lifespan, capsys
):
    server = _interrupted_foreground_server()
    if not require_lifespan:
        del server.lifespan

    launcher._serve_foreground(server, require_lifespan=require_lifespan)

    server.run.assert_called_once_with()
    assert capsys.readouterr() == ("", "")


@pytest.mark.parametrize(
    "overrides",
    [
        {"started": False},
        {"should_exit": False},
        {"force_exit": True},
        {"servers": []},
        {
            "servers": [
                SimpleNamespace(is_serving=lambda: False),
                SimpleNamespace(is_serving=lambda: True),
            ]
        },
    ],
    ids=[
        "not_started",
        "exit_not_requested",
        "forced",
        "no_listeners",
        "active_listener",
    ],
)
def test_foreground_interrupt_refuses_unconfirmed_server_shutdown(overrides):
    server = _interrupted_foreground_server(**overrides)

    with pytest.raises(ValueError):
        launcher._serve_foreground(server, require_lifespan=False)

    server.run.assert_called_once_with()


@pytest.mark.parametrize(
    "fault",
    ["shutdown_not_completed", "startup_failed", "shutdown_failed", "error_occurred"],
)
def test_foreground_interrupt_refuses_unconfirmed_lifespan_shutdown(fault):
    server = _interrupted_foreground_server()
    if fault == "shutdown_not_completed":
        server.lifespan.shutdown_event.clear()
    else:
        setattr(server.lifespan, fault, True)

    with pytest.raises(ValueError):
        launcher._serve_foreground(server, require_lifespan=True)

    server.run.assert_called_once_with()


@pytest.mark.parametrize("failure", [None, "unexpected_pipe_data", "lifespan"])
def test_desktop_owner_pipe_drives_actual_uvicorn_shutdown(failure):
    events = []

    async def application(scope, receive, send):
        assert scope["type"] == "lifespan"
        assert await receive() == {"type": "lifespan.startup"}
        events.append("startup")
        await send({"type": "lifespan.startup.complete"})
        assert await receive() == {"type": "lifespan.shutdown"}
        events.append("shutdown")
        await send(
            {"type": "lifespan.shutdown.failed", "message": "synthetic cleanup failure"}
            if failure == "lifespan"
            else {"type": "lifespan.shutdown.complete"}
        )

    server = uvicorn.Server(
        uvicorn.Config(
            application,
            host="127.0.0.1",
            port=0,
            lifespan="on",
            log_config=None,
            log_level="critical",
        )
    )
    control_fd, write_fd = os.pipe()
    owner_wait = threading.Event()

    def owner():
        try:
            for _ in range(100):
                if server.started:
                    events.append("owner_stop")
                    if failure == "unexpected_pipe_data":
                        os.write(write_fd, b"x")
                    return
                owner_wait.wait(0.05)
        finally:
            os.close(write_fd)

    parent = threading.Thread(target=owner)
    parent.start()
    try:
        if failure is None:
            launcher._serve_desktop(server, control_fd, require_lifespan=True)
        else:
            with pytest.raises(ValueError):
                launcher._serve_desktop(server, control_fd, require_lifespan=True)
    finally:
        parent.join(timeout=6)
        os.close(control_fd)
    assert not parent.is_alive()
    assert events == ["startup", "owner_stop", "shutdown"]


@pytest.fixture
def synthetic_git_source(tmp_path):
    """Real isolated Git/archive; actual migration bytes, synthetic history."""
    source = tmp_path / "synthetic-source"
    source.mkdir()
    names = list(tool._DEPENDENCIES)
    names.extend(
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "migrations").rglob("*.py")
        if "__pycache__" not in path.parts
    )
    for name in names:
        target = source / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    (source / "empty.py").touch()
    manifest.write_manifest(source, source / "MANIFEST.sha256")
    for arguments in (
        ["init", "--quiet"],
        ["config", "core.autocrlf", "false"],
        ["add", "."],
        [
            "-c",
            "user.name=Synthetic fixture",
            "-c",
            "user.email=fixture@invalid.invalid",
            "commit",
            "--quiet",
            "-m",
            "Synthetic installer data only",
        ],
    ):
        result = subprocess.run(
            ["git", "-C", str(source), *arguments], capture_output=True, check=False
        )
        assert result.returncode == 0, result.stderr
    return source


def staged(tmp_path, source):
    destination = tmp_path / "release"
    document = tool.stage(destination, source=source)
    return destination, document, tool.sha(tool.canonical(document))


def test_real_git_stage_exact_archive_and_reinstall_are_idempotent(
    tmp_path, synthetic_git_source
):
    root, document, identity = staged(tmp_path, synthetic_git_source)
    assert tool.verify(root, identity) == document
    assert document["migration"]["head"] == "0058"
    assert document["migration"]["count"] == 59
    assert (
        document["application_version"]
        == configuration.Settings.model_fields["app_version"].default
    )
    assert document["execution_authority"] is document["startup_trust"] is False
    assert (root / "source/empty.py").read_bytes() == b""
    before = {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    }
    assert tool.stage(root, source=synthetic_git_source) == document
    assert {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in root.rglob("*")
        if path.is_file()
    } == before


def test_real_git_stage_and_verify_long_source_path(tmp_path, synthetic_git_source):
    original = max(
        synthetic_git_source.glob("migrations/versions/*.py"),
        key=lambda path: len(path.name),
    )
    member = original.relative_to(synthetic_git_source)
    short_target = tmp_path / "release" / "source" / member
    short_units = len(str(short_target).encode("utf-16-le")) // 2
    depth = tmp_path / ("d" * max(1, 267 - short_units))
    depth.mkdir()
    root = depth / "release"
    target = root / "source" / member
    assert len(str(target).encode("utf-16-le")) // 2 > 260
    exact = original.read_bytes()

    document = tool.stage(root, source=synthetic_git_source)
    identity = tool.sha(tool.canonical(document))
    assert document["files"][member.as_posix()] == tool.sha(exact)
    # Independent native spelling, without the installer's path helper.
    leaf = Path("\\\\?\\" + str(target)) if os.name == "nt" else target
    assert leaf.read_bytes() == exact
    package_bytes = (root / "package.json").read_bytes()
    assert tool.verify(root, identity) == document
    assert tool.stage(root, source=synthetic_git_source) == document
    assert (
        leaf.read_bytes() == exact
        and (root / "package.json").read_bytes() == package_bytes
    )

    leaf.write_bytes(b"declared synthetic change")
    for operation in (
        lambda: tool.verify(root, identity),
        lambda: tool.stage(root, source=synthetic_git_source),
    ):
        with pytest.raises(tool.WindowsToolRefused):
            operation()
    assert leaf.read_bytes() == b"declared synthetic change"
    assert (root / "package.json").read_bytes() == package_bytes


def test_interrupted_stage_remains_occupied_without_automatic_repair(
    tmp_path, synthetic_git_source
):
    root = tmp_path / "interrupted-release"
    source = root / "source"
    source.mkdir(parents=True)
    retained = source / "empty.py"
    retained.write_bytes(b"declared synthetic interrupted stage")

    with pytest.raises(FileNotFoundError):
        tool.stage(root, source=synthetic_git_source)
    assert retained.read_bytes() == b"declared synthetic interrupted stage"
    assert set(root.iterdir()) == {source}
    assert set(source.iterdir()) == {retained}


def test_plan_does_not_create_any_installation(tmp_path, synthetic_git_source):
    root = tmp_path / "not-created"
    document = tool.stage(root, source=synthetic_git_source, dry_run=True)
    assert not root.exists()
    assert document["installed_database_modified"] is False


@pytest.mark.parametrize(
    "operation", ["source", "archive", "identity", "extra", "hardlink"]
)
def test_package_drift_refuses_without_repair_or_overwrite(
    tmp_path, synthetic_git_source, operation
):
    root, _, identity = staged(tmp_path, synthetic_git_source)
    if operation == "source":
        (root / "source/pyproject.toml").write_bytes(b"changed")
    elif operation == "archive":
        with (root / "source.zip").open("ab") as stream:
            stream.write(b"tamper")
    elif operation == "identity":
        identity = "0" * 64
    elif operation == "extra":
        (root / "source/.env").write_bytes(b"private=must_refuse")
    else:
        (root / "linked").hardlink_to(root / "source/pyproject.toml")
    with pytest.raises(tool.WindowsToolRefused):
        tool.verify(root, identity)


def test_dirty_source_and_existing_unknown_directory_refuse(
    tmp_path, synthetic_git_source
):
    (synthetic_git_source / "untracked.txt").write_text("do not discard")
    with pytest.raises(tool.WindowsToolRefused):
        tool.stage(tmp_path / "dirty-release", source=synthetic_git_source)
    assert (synthetic_git_source / "untracked.txt").read_text() == "do not discard"


@pytest.mark.parametrize(
    "name",
    [
        "../escape",
        "C:/escape",
        "folder\\escape",
        ".env",
        "folder/token.key",
        "private/thing",
        "one:stream",
        "NUL.txt",
        "COM1.py",
        "folder./x",
        "trailing /x",
    ],
)
def test_archive_path_private_and_traversal_refusal(name):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w") as archive:
        # ZipInfo normally normalizes Windows separators. Set the actual raw
        # member afterward to exercise an untrusted noncanonical archive.
        entry = zipfile.ZipInfo("placeholder")
        entry.filename = name
        archive.writestr(entry, b"synthetic")
    with pytest.raises(tool.WindowsToolRefused):
        tool._archive_members(stream.getvalue())


def test_case_conflict_and_symlink_archive_refuse():
    for symlink in (False, True):
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            if symlink:
                entry = zipfile.ZipInfo("link")
                entry.external_attr = 0o120777 << 16
                archive.writestr(entry, b"target")
            else:
                archive.writestr("A.py", b"1")
                archive.writestr("a.py", b"2")
        with pytest.raises(tool.WindowsToolRefused):
            tool._archive_members(stream.getvalue())


def document(mode="analysis", **changes):
    return {
        "mode": mode,
        "port": 8128,
        "settings": {"api_token": "synthetic_token_" + "a" * 48},
        "live_runtime": None,
    } | changes


def test_every_field_explicitly_suppresses_ambient_environment_and_cwd_env(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".env").write_text(
        "LIVE_TRADING=true\nOKX_DEMO_AUTO_EXECUTION=true\nAPI_TOKEN=secret_from_untrusted_cwd\n"
    )
    monkeypatch.setenv("LIVE_TRADING", "true")
    monkeypatch.setenv("DATABASE_URL", "not_a_database")
    monkeypatch.setenv("CTCC_DEMO_HIGH_VOL_MOMENTUM_V2", "true")
    values = profile._values(configuration.Settings, document())
    assert set(values) == set(configuration.Settings.model_fields)
    result = configuration.Settings(_env_file=None, **values)
    assert result.api_token_value == document()["settings"]["api_token"]
    assert (
        result.live_trading
        is result.okx_live_allow_order_writes
        is result.okx_demo_auto_execution
        is False
    )
    assert result.ctcc_demo_high_vol_momentum_v2 is False
    assert result.trading_mode == "analysis_only"
    assert result.database_url != "not_a_database"


def test_live_unconfigured_page_settings_default_off_and_legacy_fences_stay_off():
    result = configuration.Settings(
        _env_file=None, **profile._values(configuration.Settings, document("live"))
    )
    assert result.trading_mode == "analysis_only"
    assert (
        result.okx_live_enabled
        is result.live_trading
        is result.okx_live_allow_order_writes
        is False
    )
    assert result.okx_live_auto_execution is False


def _synthetic_live_profile_settings(origin):
    return {
        "okx_live_api_key": "synthetic-key",
        "okx_live_api_secret": "synthetic-secret",
        "okx_live_api_passphrase": "synthetic-passphrase",
        "okx_live_expected_uid": "123456",
        "okx_live_expected_main_uid": "789012",
        "okx_live_rest_base_url": origin,
    }


@pytest.mark.parametrize(
    ("selected", "recorded", "fault"),
    [
        ("global", "global", None),
        ("eea", "eea", None),
        ("global", "eea", "region"),
        ("global", "global", "noncanonical_origin"),
        ("global", "global", "uid"),
        ("global", "global", "main_uid"),
        ("global", "global", "missing"),
        ("global", "global", "digest"),
        ("global", None, "stray"),
        ("global", "global", "ambiguous_manifest"),
    ],
)
def test_live_profile_reader_binds_local_uid_pins_and_manifest_route(
    monkeypatch, tmp_path, selected, recorded, fault
):
    module_path = tmp_path / "package/source/app/config/windows_tool_profile_0058_v1.py"
    runtime_path = tmp_path / "private/live-runtime.json"
    profile_path = tmp_path / "private/tool-profile.json"
    monkeypatch.setattr(profile, "__file__", str(module_path))
    monkeypatch.setattr(tool, "verify", Mock())
    runtime_raw = tool.canonical(
        {"schema": profile._LIVE_RUNTIME_SCHEMA, "region": recorded}
    )
    if fault == "ambiguous_manifest":
        runtime_raw = runtime_raw.replace(b"{", b'{"region":"eea",', 1)
    data = {
        "schema": profile.SCHEMA,
        "package_root": str(tmp_path / "package"),
        "package_identity_sha256": "a" * 64,
        **document("live"),
    }
    data["settings"].update(
        _synthetic_live_profile_settings(profile._LIVE_ORIGINS[selected])
    )
    if recorded is not None:
        data["live_runtime"] = {
            "path": str(runtime_path),
            "sha256": "0" * 64 if fault == "digest" else tool.sha(runtime_raw),
        }
    if fault == "uid":
        data["settings"]["okx_live_expected_uid"] = " 123456"
    elif fault == "main_uid":
        data["settings"]["okx_live_expected_main_uid"] = "000789012"
    elif fault == "missing":
        del data["settings"]["okx_live_expected_uid"]
    elif fault == "noncanonical_origin":
        data["settings"]["okx_live_rest_base_url"] += "/"
    raw = {profile_path: tool.canonical(data), runtime_path: runtime_raw}
    monkeypatch.setattr(profile, "_private", raw.__getitem__)
    if fault is None:
        assert profile.read_profile(profile_path) == data
    else:
        with pytest.raises(tool.WindowsToolRefused):
            profile.read_profile(profile_path)


def test_configured_live_launch_binds_private_profile_before_loading_settings(tmp_path):
    runtime_path = tmp_path / "live-runtime.json"
    profile_path = tmp_path / "tool-profile.json"
    runtime_raw = tool.canonical(
        {"schema": profile._LIVE_RUNTIME_SCHEMA, "region": "global"}
    )
    runtime_path.write_bytes(runtime_raw)
    data = {
        "schema": profile.SCHEMA,
        "package_root": str(tmp_path / "package"),
        "package_identity_sha256": "a" * 64,
        **document(
            "live",
            live_runtime={"path": str(runtime_path), "sha256": tool.sha(runtime_raw)},
        ),
    }
    data["settings"].update(
        _synthetic_live_profile_settings(profile._LIVE_ORIGINS["global"])
    )
    profile_path.write_bytes(tool.canonical(data))
    # A new process exercises the cold import order that the desktop uses.
    # Only private-file custody and package verification use fixture bytes.
    probe = """
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, sys.argv[1])
from app.config import settings as configuration
from app.config import windows_tool_profile_0058_v1 as profile
from scripts import launch_windows_tool_0058_v1 as launcher
from scripts import windows_tool_0058_v1 as tool

def deny_io(event, _):
    if event in {"socket.connect", "socket.getaddrinfo", "subprocess.Popen"}:
        raise AssertionError("settings loading attempted external I/O")

sys.addaudithook(deny_io)
fixture = Path(sys.argv[2])
module_path = fixture.parent / "package/source/app/config/windows_tool_profile_0058_v1.py"
assert configuration.get_settings.cache_info().currsize == 0
with (
    patch.object(profile, "__file__", str(module_path)),
    patch.object(profile, "_private", Path.read_bytes),
    patch.object(tool, "verify"),
):
    assert launcher.configure_process(fixture, expected_mode="live")["mode"] == "live"
    settings = configuration.get_settings()
    assert settings.okx_live_enabled and settings.trading_mode == "live"
    assert settings.okx_live_expected_uid.get_secret_value() == "123456"
    assert settings.okx_live_expected_main_uid.get_secret_value() == "789012"
    assert not settings.live_trading
    assert not settings.okx_live_allow_order_writes
    assert not settings.okx_live_auto_execution
"""
    result = subprocess.run(
        (sys.executable, "-I", "-B", "-c", probe, str(ROOT), str(profile_path)),
        cwd=tmp_path,
        env={
            key: value
            for key, value in os.environ.items()
            if key.upper() in {"SYSTEMROOT", "WINDIR", "PATH", "TEMP", "TMP"}
        },
        capture_output=True,
        check=False,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")


@pytest.mark.parametrize("setup", ["blank", "matching", "mismatched", "invalid_uid"])
def test_live_wizard_validates_the_private_binding_before_creating_files(
    monkeypatch, tmp_path, setup, capsys
):
    package_root = tmp_path / "package"
    private = tmp_path / "created-private-profile"
    runtime_path = tmp_path / "existing-runtime.json"
    scripted_inputs = iter([""] if setup == "blank" else [str(runtime_path), "global"])
    monkeypatch.setattr("builtins.input", lambda _question: next(scripted_inputs))
    monkeypatch.setattr(wizard.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(wizard.sys, "stderr", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(tool, "_SOURCE", package_root / "source")
    monkeypatch.setattr(tool, "verify", Mock())
    monkeypatch.setattr(tool, "verify_dependencies", Mock())
    write = Mock()
    create = Mock(return_value=private)
    monkeypatch.setattr(tool, "_new", write)
    monkeypatch.setattr(wizard, "create_private_root", create)
    runtime_raw = tool.canonical(
        {
            "schema": profile._LIVE_RUNTIME_SCHEMA,
            "region": "eea" if setup == "mismatched" else "global",
        }
    )
    read = Mock(return_value=runtime_raw)
    monkeypatch.setattr(profile, "_private", read)
    secrets = list(
        _synthetic_live_profile_settings(profile._LIVE_ORIGINS["global"]).values()
    )
    secrets = secrets[:-1]
    if setup == "invalid_uid":
        secrets[-2] = "invalid-uid"
    solicit = Mock(side_effect=secrets)
    monkeypatch.setattr(wizard, "_secret", solicit)
    if setup in ("blank", "matching"):
        assert wizard.configure(package_root, "a" * 64, "live", 8128) == (
            private / "tool-profile.json"
        )
        create.assert_called_once_with()
        assert write.call_count == 2
        written = json.loads(write.call_args_list[0].args[1])
        if setup == "blank":
            assert written["live_runtime"] is None
            assert set(written["settings"]) == {"api_token"}
            read.assert_not_called()
            solicit.assert_not_called()
        else:
            assert written["live_runtime"] == {
                "path": str(runtime_path),
                "sha256": tool.sha(runtime_raw),
            }
    else:
        with pytest.raises(tool.WindowsToolRefused):
            wizard.configure(package_root, "a" * 64, "live", 8128)
        create.assert_not_called()
        write.assert_not_called()
    output = capsys.readouterr()
    assert all(secret not in output.out for secret in secrets)


@pytest.mark.parametrize("status", ["SIGNED_CONFIG_OBSERVED", "IP_NOT_WHITELISTED"])
def test_prompted_demo_connection_reads_once_with_closed_settings(
    monkeypatch, tmp_path, capsys, status
):
    lock = tmp_path / "runtime-operation.lock"
    lock.write_bytes(b"0")
    env_file = tmp_path / ".env"
    env_file.write_text("OKX_DEMO_AUTO_EXECUTION=true\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("OKX_DEMO_ALLOW_ORDER_WRITES", "true")
    monkeypatch.setenv("OKX_LIVE_ENABLED", "true")
    monkeypatch.setattr(wizard.sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(wizard.sys, "stderr", SimpleNamespace(isatty=lambda: True))
    verify, runtime = Mock(), Mock()
    monkeypatch.setattr(tool, "verify", verify)
    monkeypatch.setattr(launcher, "_require_installed_runtime", runtime)
    configure = Mock(side_effect=AssertionError)
    monkeypatch.setattr(wizard, "configure", configure)
    supplied = ("synthetic-key", "synthetic-secret", "synthetic-passphrase")
    prompt = Mock(side_effect=supplied)
    monkeypatch.setattr(wizard, "_secret", prompt)
    result = {**demo_connection._STOPPED, "status": status}
    if status == "IP_NOT_WHITELISTED":
        result["okx_code"] = "50110"
    probe = AsyncMock(return_value=result)
    monkeypatch.setattr(demo_connection, "check_demo_connection", probe)

    assert wizard.main(
        [
            "--package",
            str(tmp_path),
            "--identity-sha256",
            "a" * 64,
            "--mode",
            "demo",
            "--port",
            "8128",
            "--check-demo-connection",
        ]
    ) == (0 if status == "SIGNED_CONFIG_OBSERVED" else 1)

    verify.assert_called_once_with(tmp_path, "a" * 64)
    runtime.assert_called_once_with({"package_root": str(tmp_path)})
    configure.assert_not_called()
    assert [call.args[0] for call in prompt.call_args_list] == [
        "Demo API key",
        "Demo API secret",
        "Demo API passphrase",
    ]
    probe.assert_awaited_once()
    kwargs = probe.await_args.kwargs
    assert kwargs["include_key_policy"] is True
    settings = kwargs["settings"]
    assert settings.okx_demo_credentials_configured
    assert settings.okx_demo_rest_base_url == "https://openapi.okx.com"
    assert settings.okx_demo_read_max_retries == 0
    assert settings.okx_demo_enabled is True
    assert (
        settings.okx_demo_allow_order_writes
        is settings.okx_demo_auto_execution
        is False
    )
    assert settings.okx_live_enabled is settings.okx_ws_enabled is False
    assert settings.notion_outbox_enabled is settings.submission_outbox_enabled is False
    assert {path.name for path in tmp_path.iterdir()} == {lock.name, env_file.name}
    assert lock.read_bytes() == b"0"
    assert capsys.readouterr() == (tool.canonical(result).decode("ascii") + "\n", "")


@pytest.mark.parametrize("fault", ["mode", "tty", "lock", "package", "runtime"])
def test_prompted_demo_connection_refuses_before_secrets_or_network(
    monkeypatch, tmp_path, capsys, fault
):
    if fault != "lock":
        (tmp_path / "runtime-operation.lock").write_bytes(b"0")
    monkeypatch.setattr(
        wizard.sys, "stdin", SimpleNamespace(isatty=lambda: fault != "tty")
    )
    monkeypatch.setattr(wizard.sys, "stderr", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(
        tool, "verify", Mock(side_effect=ValueError if fault == "package" else None)
    )
    monkeypatch.setattr(
        launcher,
        "_require_installed_runtime",
        Mock(side_effect=ValueError if fault == "runtime" else None),
    )
    prompt, probe = Mock(), AsyncMock()
    monkeypatch.setattr(wizard, "_secret", prompt)
    monkeypatch.setattr(demo_connection, "check_demo_connection", probe)

    mode = "live" if fault == "mode" else "demo"
    assert wizard._check_prompted_demo_connection(tmp_path, "a" * 64, mode, 8128) == 1

    prompt.assert_not_called()
    probe.assert_not_called()
    assert (tmp_path / "runtime-operation.lock").exists() is (fault != "lock")
    assert json.loads(capsys.readouterr().out) == {
        **demo_connection._STOPPED,
        "status": "CHECK_UNAVAILABLE",
    }


@pytest.mark.parametrize(
    ("mode", "configured"), [("live", True), ("live", False), ("demo", False)]
)
def test_windows_launcher_sets_runtime_path_and_digest_as_a_pair(
    tmp_path, monkeypatch, mode, configured
):
    path = tmp_path / "wrapper.json"
    runtime = {"path": str(tmp_path / "live-runtime.json"), "sha256": "a" * 64}
    doc = document(mode, live_runtime=runtime if configured else None)
    path_env = profile.LIVE_RUNTIME_CONFIG_ENVIRONMENT_NAME
    sha_env = profile.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME
    monkeypatch.setenv(path_env, "ambient-path")
    monkeypatch.setenv(sha_env, "ambient-digest")
    monkeypatch.setenv(profile.ENVIRONMENT_NAME, "ambient-profile")

    def read_profile(actual):
        assert actual == path
        assert path_env not in os.environ and sha_env not in os.environ
        return doc

    settings = Mock()
    settings.cache_info.return_value = SimpleNamespace(currsize=0)
    monkeypatch.setattr(profile, "read_profile", read_profile)
    monkeypatch.setattr(configuration, "get_settings", settings)

    assert launcher.configure_process(path) is doc
    settings.assert_called_once_with()
    assert os.environ[profile.ENVIRONMENT_NAME] == str(path)
    assert (os.environ.get(path_env), os.environ.get(sha_env)) == (
        (runtime["path"], runtime["sha256"]) if configured else (None, None)
    )


def test_demo_source_settings_use_only_request_owned_capabilities(monkeypatch):
    monkeypatch.setenv("OKX_WS_PUBLIC_URL", "wss://wspap.okx.com:8443/ws/v5/public")
    monkeypatch.setenv("OKX_DEMO_REST_BASE_URL", "https://us.okx.com")
    settings = {
        "api_token": "synthetic_" + "a" * 48,
        "okx_demo_api_key": "synthetic_key",
        "okx_demo_api_secret": "synthetic_secret",
        "okx_demo_api_passphrase": "synthetic_passphrase",
        "ctcc_native_pg_tls_ca_file": "synthetic_ca_not_opened",
        "ctcc_native_pg_tls_ca_sha256": "a" * 64,
    }
    result = configuration.Settings(
        _env_file=None,
        **profile._values(configuration.Settings, document("demo", settings=settings)),
    )
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        require_manual_demo_settings_0056_v1,
    )

    require_manual_demo_settings_0056_v1(result)
    assert result.ctcc_native_demo_manual_lifespan_0056_v1 is True
    assert result.okx_ws_public_url == "wss://wspap.okx.com:443/ws/v5/public"
    assert result.okx_demo_rest_base_url == "https://openapi.okx.com"
    assert result.okx_demo_auto_execution is result.okx_demo_allow_order_writes is True
    assert result.okx_demo_continuous_session_enabled is False
    assert result.okx_live_allow_order_writes is False
    assert result.okx_demo_read_max_retries == result.okx_public_max_retries == 0


def test_native_demo_risk_preset_keeps_runtime_fences_and_freezes_scoped_math(
    monkeypatch,
):
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        require_manual_demo_settings_0056_v1,
    )
    from app.demo_automation import risk_profile
    from app.trade_qualification import owned_demo_risk_policy as risk_policy

    switches = (
        "okx_demo_score_risk_enabled",
        "okx_demo_capital_bucket_enabled",
        "okx_demo_structural_dynamic_leverage_enabled",
        "okx_demo_continuous_session_enabled",
    )
    preset = configuration.NATIVE_DEMO_RISK_PRESET_V1
    monkeypatch.setenv("CTCC_NATIVE_DEMO_RISK_PRESET", "ambient_malformed")
    monkeypatch.setenv("OKX_DEMO_CONTINUOUS_SESSION_ENABLED", "true")
    monkeypatch.setenv("OKX_DEMO_TRADE_COOLDOWN_SECONDS", "0")

    doc = document("demo")
    doc["settings"].update(
        okx_demo_api_key="synthetic_key",
        okx_demo_api_secret="synthetic_secret",
        okx_demo_api_passphrase="synthetic_passphrase",
    )
    old = profile.build_profile_settings(configuration.Settings, doc)
    assert old.ctcc_native_demo_risk_preset is None
    assert old.okx_demo_max_open_positions == 1
    require_manual_demo_settings_0056_v1(old)
    with pytest.raises(
        risk_policy.OwnedRiskPolicyError, match="owned_risk_required_guard_disabled"
    ):
        risk_policy.prepare_native_demo_risk_config_v1(old)

    doc["settings"][profile.DEMO_RISK_PRESET_KEY] = preset
    actual = profile.build_profile_settings(configuration.Settings, doc)
    require_manual_demo_settings_0056_v1(actual)
    assert actual.ctcc_native_demo_risk_preset == preset
    assert actual.okx_demo_max_open_positions == 2
    assert actual.okx_demo_trade_cooldown_seconds == 1800
    assert all(getattr(actual, name) is False for name in switches)
    assert actual.okx_live_allow_order_writes is actual.okx_live_auto_execution is False
    assert actual.okx_demo_allow_order_writes is old.okx_demo_allow_order_writes is True
    assert actual.okx_demo_auto_execution is old.okx_demo_auto_execution is True
    assert actual.okx_ws_enabled is old.okx_ws_enabled is True
    assert actual.okx_demo_credentials_configured is actual.api_token_is_safe is True

    monkeypatch.setattr(configuration, "get_settings", lambda: actual)
    with pytest.raises(
        risk_policy.OwnedRiskPolicyError,
        match="owned_risk_native_preset_settings_unbound",
    ):
        risk_policy.prepare_native_demo_risk_config_v1(actual.model_copy())

    projection, identity = risk_policy.prepare_native_demo_risk_config_v1(actual)
    assert projection is not actual
    assert all(getattr(projection, name) is True for name in switches)
    assert projection.ctcc_native_demo_risk_preset is None
    assert projection.okx_demo_trade_cooldown_seconds == 0
    assert projection.okx_demo_max_open_positions == actual.okx_demo_max_open_positions
    assert risk_profile.score_risk_tier(98, projection).leverage == 20
    assert (
        projection.ctcc_native_demo_manual_lifespan_0056_v1
        is projection.okx_demo_allow_order_writes
        is projection.okx_demo_auto_execution
        is projection.okx_ws_enabled
        is projection.notion_outbox_enabled
        is projection.submission_outbox_enabled
        is False
    )
    assert projection.api_token_value == projection.notion_outbox_token_file == ""
    assert projection.okx_demo_credentials_configured is False
    digest_data = json.loads(identity.canonical_json)
    assert digest_data["native_demo_risk_preset"] == preset
    assert digest_data["settings"]["okx_demo_structural_extreme_risk_pct"] == "0.005"
    assert digest_data["settings"]["okx_demo_portfolio_max_risk_pct"] == "0.01"
    assert digest_data["settings"]["okx_demo_portfolio_max_margin_pct"] == "0.6"
    assert digest_data["settings"]["okx_demo_position_margin_bucket_usdt"] == "300"
    assert identity == risk_policy.freeze_demo_risk_config(actual)
    assert identity.execution_authority is False
    assert all(getattr(actual, name) is False for name in switches)
    assert actual.okx_demo_trade_cooldown_seconds == 1800


def test_native_demo_risk_preset_loads_once_in_a_fresh_process(tmp_path):
    doc = document("demo")
    doc["settings"].update(
        okx_demo_api_key="synthetic_key",
        okx_demo_api_secret="synthetic_secret",
        okx_demo_api_passphrase="synthetic_passphrase",
        ctcc_native_pg_tls_ca_file="synthetic_ca_not_opened",
        ctcc_native_pg_tls_ca_sha256="a" * 64,
        **{profile.DEMO_RISK_PRESET_KEY: configuration.NATIVE_DEMO_RISK_PRESET_V1},
    )
    program = """
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, sys.argv[1])
from app.config import settings as configuration
from app.config import windows_tool_profile_0058_v1 as profile
from scripts import configure_windows_tool_0058_v1 as wizard

os.environ["LIVE_TRADING"] = "true"
os.environ["OKX_DEMO_AUTO_EXECUTION"] = "true"
if sys.platform == "win32":
    root = wizard.create_private_root()
else:
    root = Path(sys.argv[2]) / "private-setup"
    root.mkdir(mode=0o700)
try:
    child = wizard._new_private_evidence_directory(root, "demo-evidence")
    assert child == root / "demo-evidence" and child.is_dir()
    child.rmdir()
    import builtins
    # The isolated subprocess uses the Windows runner's native code page.
    # Capture the Chinese wizard output using the same encoding at both ends.
    sys.stdout.reconfigure(encoding="utf-8")
    builtins.input = lambda prompt: "3"
    reporting = {}
    outbox = root / "notion-outbox"
    try:
        wizard._link_existing_notion(reporting, root)
        assert reporting["submission_outbox_root"] == str(outbox) and outbox.is_dir()
        assert reporting["submission_outbox_enabled"] is True
        assert reporting["notion_outbox_enabled"] is False
    finally:
        if outbox.exists():
            outbox.rmdir()
finally:
    root.rmdir()
assert "app.trade_qualification.account_native_proof_storage" not in sys.modules

document = json.load(sys.stdin)
profile.read_profile = lambda path: document
os.environ[profile.ENVIRONMENT_NAME] = "synthetic-private-profile"
assert configuration.get_settings.cache_info().currsize == 0
actual = configuration.get_settings()
assert configuration.get_settings() is actual
assert actual.ctcc_native_demo_risk_preset == configuration.NATIVE_DEMO_RISK_PRESET_V1
assert not actual.okx_demo_continuous_session_enabled
assert "app.exchange.okx.public_rest" not in sys.modules
"""
    completed = subprocess.run(
        [sys.executable, "-I", "-B", "-c", program, str(ROOT), str(tmp_path)],
        input=json.dumps(doc),
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "報表設定只套用於新設定檔" in completed.stdout


@pytest.mark.parametrize(
    ("mode", "field", "value"),
    [
        *(
            (
                mode,
                profile.DEMO_RISK_PRESET_KEY,
                configuration.NATIVE_DEMO_RISK_PRESET_V1,
            )
            for mode in (
                "demo",
                "analysis",
                "demo-recovery",
                *profile.REPORT_MODES,
                "live",
            )
        ),
        ("demo", profile.DEMO_RISK_PRESET_KEY, "unknown"),
        ("demo", profile.DEMO_RISK_PRESET_KEY, None),
        (
            "demo",
            "ctcc_native_demo_risk_preset",
            configuration.NATIVE_DEMO_RISK_PRESET_V1,
        ),
        ("demo", "okx_demo_continuous_session_enabled", True),
    ],
)
def test_native_demo_risk_preset_is_a_closed_demo_profile_field(
    monkeypatch, tmp_path, mode, field, value
):
    root = tmp_path / "package"
    monkeypatch.setattr(
        profile,
        "__file__",
        str(root / "source/app/config/windows_tool_profile_0058_v1.py"),
    )
    data = {
        "schema": profile.SCHEMA,
        "package_identity_sha256": "a" * 64,
        **document(mode, package_root=str(root)),
    }
    if mode in profile.REPORT_MODES:
        data["settings"] = dict.fromkeys(profile._REPORT_SETTINGS, "synthetic")
    data["settings"][field] = value
    monkeypatch.setattr(profile, "_private", Mock(return_value=tool.canonical(data)))
    monkeypatch.setattr(tool, "verify", Mock())

    if mode == "demo" and (field, value) == (
        profile.DEMO_RISK_PRESET_KEY,
        configuration.NATIVE_DEMO_RISK_PRESET_V1,
    ):
        assert profile.read_profile(tmp_path / "profile.json") == data
    else:
        with pytest.raises(tool.WindowsToolRefused):
            profile.read_profile(tmp_path / "profile.json")


def test_demo_recovery_source_settings_keep_all_venue_writes_and_workers_disabled():
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        require_manual_demo_recovery_only_settings_0059_v1,
    )

    result = configuration.Settings(
        _env_file=None,
        **profile._values(configuration.Settings, document("demo-recovery")),
    )
    require_manual_demo_recovery_only_settings_0059_v1(result)
    assert result.trading_mode == "okx_demo"
    assert result.okx_demo_enabled is True
    assert result.okx_demo_allow_order_writes is False
    assert result.okx_demo_auto_execution is False
    assert result.notion_outbox_enabled is result.submission_outbox_enabled is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("pinned", "observed"),
    [
        ("0059", "0058"),
        ("0059", "0059"),
        ("0062", "0062"),
        ("0062", "0059"),
        ("0063", "0063"),
        ("0063", "0062"),
    ],
)
async def test_windows_demo_recovery_launcher_requires_physical_successor(
    monkeypatch, pinned, observed
):
    from app import main
    from app.domain.native_database_profile_v1 import DB0059, DB0062, DB0063

    @asynccontextmanager
    async def startup(instance):
        instance.state.native_manual_demo_database_head = observed
        instance.state.native_manual_demo_recovery_confirmed = True
        yield

    application = SimpleNamespace(
        state=SimpleNamespace(),
        router=SimpleNamespace(lifespan_context=startup),
    )
    preflight = AsyncMock(return_value=pinned)
    monkeypatch.setattr(main, "app", application)
    monkeypatch.setattr(launcher, "_require_actual_demo_profile", preflight)
    assert launcher.build_tool(document("demo-recovery")) is application
    if observed == pinned:
        async with application.router.lifespan_context(application):
            assert application.state.native_manual_demo_database_head == pinned
    else:
        with pytest.raises(tool.WindowsToolRefused):
            async with application.router.lifespan_context(application):
                pytest.fail("Manual startup changed the physical database profile")
    preflight.assert_awaited_once_with((DB0059, DB0062, DB0063))


def test_private_loader_failure_is_fixed_and_unset_get_settings_unchanged(monkeypatch):
    configuration.get_settings.cache_clear()
    monkeypatch.delenv(profile.ENVIRONMENT_NAME, raising=False)
    monkeypatch.setenv("ENVIRONMENT", "test")
    assert configuration.get_settings().environment == "test"
    configuration.get_settings.cache_clear()
    monkeypatch.setenv(
        profile.ENVIRONMENT_NAME, "synthetic_secret_path_must_not_escape"
    )
    with pytest.raises(tool.WindowsToolRefused) as error:
        configuration.get_settings()
    assert str(error.value) == "windows_tool_0058_profile_refused"
    configuration.get_settings.cache_clear()


def test_launch_check_refuses_host_interpreter_and_never_starts_provider(
    tmp_path, monkeypatch, capsys
):
    doc = document(package_root=str(tmp_path), package_identity_sha256="a" * 64)
    monkeypatch.setattr(launcher, "configure_process", lambda _, **_expected: doc)
    monkeypatch.setattr(
        launcher,
        "build_tool",
        lambda _: pytest.fail("host-interpreter check imported app"),
    )
    assert launcher.main(["--profile", str(tmp_path / "profile.json"), "--check"]) == 1
    assert "launch_refused" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("actual", "expected", "operation"),
    [
        ("demo", "live", "--check"),
        ("live", "demo", "--serve"),
        ("demo", "demo-recovery", "--serve"),
        ("demo-recovery", "demo", "--check"),
        ("analysis", "demo", "--serve"),
        ("demo-recovery", "demo-recovery", "--check"),
        ("live", "live", "--check"),
        ("demo", None, "--check"),
    ],
)
def test_explicit_tool_mode_matches_verified_profile_before_settings_or_application(
    tmp_path, monkeypatch, capsys, actual, expected, operation
):
    path = tmp_path / "private.json"
    existing_profile = str(tmp_path / "prior.json")
    monkeypatch.setenv(profile.ENVIRONMENT_NAME, existing_profile)
    monkeypatch.delenv(profile.LIVE_RUNTIME_CONFIG_ENVIRONMENT_NAME, raising=False)
    monkeypatch.delenv(profile.LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME, raising=False)
    read = Mock(return_value=document(actual, package_root=str(tmp_path)))
    settings = Mock()
    settings.cache_info.return_value = SimpleNamespace(currsize=0)
    dependencies = Mock()
    create_app = Mock(side_effect=AssertionError)
    monkeypatch.setattr(profile, "read_profile", read)
    monkeypatch.setattr(configuration, "get_settings", settings)
    monkeypatch.setattr(launcher, "build_tool", create_app)
    monkeypatch.setattr(tool, "verify_dependencies", dependencies)
    monkeypatch.setattr(tool, "_SOURCE", tmp_path / "source")
    monkeypatch.setattr(
        launcher.sys, "executable", str(tmp_path / "runtime/Scripts/python.exe")
    )
    monkeypatch.setattr(launcher.sys, "prefix", str(tmp_path / "runtime"))

    arguments = ["--profile", str(path), operation]
    if expected is not None:
        arguments.extend(("--expected-mode", expected))
    exit_code = launcher.main(arguments)
    reply = json.loads(capsys.readouterr().out)

    read.assert_called_once_with(path)
    create_app.assert_not_called()
    if expected is not None and actual != expected:
        assert exit_code == 1 and reply["status"] == "REFUSED"
        settings.assert_not_called()
        dependencies.assert_not_called()
        assert os.environ[profile.ENVIRONMENT_NAME] == existing_profile
    else:
        assert exit_code == 0 and reply["status"] == "LOCAL_CONFIGURATION_VERIFIED"
        assert reply["mode"] == actual and reply["execution_authority"] is False
        settings.assert_called_once_with()
        dependencies.assert_called_once_with(tmp_path)


def test_runtime_operation_lock_excludes_second_process_and_recovers_after_exit(
    tmp_path,
):
    with (
        launcher.runtime_lock(tmp_path),
        pytest.raises(OSError),
        launcher.runtime_lock(tmp_path),
    ):
        pytest.fail("parallel runtime lock admitted")
    with launcher.runtime_lock(tmp_path):
        assert (tmp_path / "runtime-operation.lock").is_file()


@pytest.mark.parametrize(
    ("mode", "matching_scope", "other_scope"),
    (
        (
            profile.REPORT63_MODE,
            profile.report63_profile_scope,
            profile.report64_profile_scope,
        ),
        (
            profile.REPORT64_MODE,
            profile.report64_profile_scope,
            profile.report63_profile_scope,
        ),
    ),
)
def test_report_profile_pins_queue_and_ignores_inherited_venue_settings(
    monkeypatch, tmp_path, mode, matching_scope, other_scope
):
    data = document(mode)
    data["settings"] = dict.fromkeys(profile._REPORT_SETTINGS, "synthetic")
    data["settings"]["ctcc_native_pg_tls_ca_sha256"] = "a" * 64
    data["settings"]["submission_outbox_root"] = str(tmp_path / "existing-report-queue")
    monkeypatch.setattr(profile, "read_profile", Mock(return_value=data))
    monkeypatch.setenv("OKX_DEMO_API_KEY", "synthetic-must-not-be-used")
    monkeypatch.setenv("OKX_DEMO_ALLOW_ORDER_WRITES", "true")
    monkeypatch.setenv("OKX_LIVE_ALLOW_ORDER_WRITES", "true")
    monkeypatch.setenv("NOTION_OUTBOX_ROOT", str(tmp_path / "other-queue"))
    path = str(tmp_path / "profile.json")
    with pytest.raises(tool.WindowsToolRefused):
        profile.load_settings(configuration.Settings, path)
    # The isolated CLI enters with an empty process settings cache.
    monkeypatch.setattr(configuration, "get_settings", Mock())
    configuration.get_settings.cache_info.return_value = SimpleNamespace(currsize=0)
    with other_scope(), pytest.raises(tool.WindowsToolRefused):
        profile.load_settings(configuration.Settings, path)
    with matching_scope():
        settings = profile.load_settings(configuration.Settings, path)
    with pytest.raises(tool.WindowsToolRefused):
        profile.load_settings(configuration.Settings, path)
    assert settings.trading_mode == "analysis_only"
    assert settings.notion_outbox_enabled and settings.submission_outbox_enabled
    assert (
        settings.notion_outbox_root
        == settings.submission_outbox_root
        == str(tmp_path / "existing-report-queue")
    )
    assert not settings.okx_demo_api_key.get_secret_value()
    assert (
        not settings.okx_demo_allow_order_writes
        and not settings.okx_live_allow_order_writes
    )
    assert not settings.api_token.get_secret_value()


@pytest.mark.parametrize("mode", profile.REPORT_MODES)
@pytest.mark.parametrize(
    "fault", (None, "embedded_credential", "missing_input", "flag")
)
def test_report_profile_accepts_only_required_report_inputs(
    monkeypatch, tmp_path, fault, mode
):
    root = tmp_path / "package"
    monkeypatch.setattr(
        profile,
        "__file__",
        str(root / "source/app/config/windows_tool_profile_0058_v1.py"),
    )
    data = {
        "schema": profile.SCHEMA,
        "package_identity_sha256": "a" * 64,
        **document(mode, package_root=str(root)),
    }
    data["settings"] = dict.fromkeys(profile._REPORT_SETTINGS, "synthetic")
    if fault == "embedded_credential":
        data["settings"]["okx_demo_api_key"] = "synthetic"
    elif fault == "missing_input":
        del data["settings"]["notion_outbox_token_file"]
    elif fault == "flag":
        data["settings"]["notion_outbox_enabled"] = True
    monkeypatch.setattr(profile, "_private", Mock(return_value=tool.canonical(data)))
    monkeypatch.setattr(tool, "verify", Mock())
    if fault:
        with pytest.raises(tool.WindowsToolRefused):
            profile.read_profile(tmp_path / "profile.json")
    else:
        assert profile.read_profile(tmp_path / "profile.json") == data


@pytest.mark.parametrize("head", ("0063", "0064"))
def test_report_installed_check_reads_exact_roles_without_starting_worker(
    monkeypatch, tmp_path, capsys, head
):
    from app.trade_evidence import native_current58_reporting_v1 as reporting
    from app.trade_evidence import runtime

    path = tmp_path / "profile.json"
    mode = f"report-{head}"
    doc = document(mode, package_root=str(tmp_path))
    configure = Mock(return_value=doc)
    settings = object()
    monkeypatch.setattr(launcher, "configure_process", configure)
    monkeypatch.setattr(configuration, "get_settings", Mock(return_value=settings))
    configuration.get_settings.cache_info.return_value = SimpleNamespace(currsize=0)
    monkeypatch.setattr(
        report_tool.sys, "executable", str(tmp_path / "runtime/Scripts/python.exe")
    )
    monkeypatch.setattr(report_tool.sys, "prefix", str(tmp_path / "runtime"))
    monkeypatch.setattr(tool, "verify_dependencies", Mock())
    monkeypatch.setattr(profile, "verify_report63_paths", Mock())
    version = head[-2:]
    other_version = "64" if version == "63" else "63"
    validate = Mock()
    monkeypatch.setattr(
        reporting, f"require_retrospective{version}_reporting_settings_v1", validate
    )
    monkeypatch.setattr(reporting, "_source_manifest", Mock())
    cap = object()
    opened = AsyncMock(return_value=cap)
    closed = AsyncMock()
    other = AsyncMock(side_effect=AssertionError("check selected a different DB head"))
    monkeypatch.setattr(
        reporting, f"acquire_retrospective{version}_reporting_v1", opened
    )
    monkeypatch.setattr(reporting, f"close_retrospective{version}_reporting_v1", closed)
    monkeypatch.setattr(
        reporting, f"acquire_retrospective{other_version}_reporting_v1", other
    )
    worker = Mock(side_effect=AssertionError("check constructed a delivery worker"))
    monkeypatch.setattr(runtime, f"Retrospective{version}NotionOutboxRuntime", worker)
    args = ["--profile", str(path), "--check"]
    if head == "0064":
        args += ["--database-head", head]
    assert report_tool.main(args) == 0
    configure.assert_called_once_with(path, expected_mode=mode)
    validate.assert_called_once_with(settings, delivery=True)
    opened.assert_awaited_once_with()
    closed.assert_awaited_once_with(cap)
    other.assert_not_awaited()
    worker.assert_not_called()
    assert json.loads(capsys.readouterr().out) == {
        "status": f"REPORTING_DB{head}_ROLES_VERIFIED",
        "execution_authority": False,
    }
    assert launcher.main(["--profile", str(path), "--check"]) == 1


@pytest.mark.parametrize("signum", (signal.SIGINT, signal.SIGTERM))
@pytest.mark.parametrize(
    "final_status, expected_exit", [("stopped", 0), ("pending", 1)]
)
def test_report_foreground_signal_reports_completed_cleanup_only(
    signum, final_status, expected_exit
):
    from scripts.run_native_retrospective_notion_outbox_0060_v1 import _run_worker

    events = []
    thread = Mock()
    thread.is_alive.return_value = False
    runtime = SimpleNamespace(_thread=thread, status="running")

    async def start():
        events.append("started")
        signal.raise_signal(signum)

    async def stop():
        await asyncio.sleep(0)
        runtime.status = final_status
        events.append("cleanup finished")

    runtime.start = start
    runtime.stop = stop
    previous_sigint = signal.getsignal(signal.SIGINT)
    previous_sigterm = signal.getsignal(signal.SIGTERM)

    assert _run_worker(runtime, once=False) == expected_exit

    assert events == ["started", "cleanup finished"]
    thread.is_alive.assert_not_called()
    assert signal.getsignal(signal.SIGINT) is previous_sigint
    assert signal.getsignal(signal.SIGTERM) is previous_sigterm


@pytest.mark.parametrize("mode", profile.REPORT_MODES)
def test_report_profile_requires_explicit_matching_launcher_before_configuration(
    monkeypatch, tmp_path, mode
):
    path = tmp_path / "tool-profile.json"
    monkeypatch.setattr(profile, "read_profile", Mock(return_value=document(mode)))
    read_settings = Mock(side_effect=AssertionError("mismatch loaded settings"))
    monkeypatch.setattr(configuration, "get_settings", read_settings)
    monkeypatch.delenv(profile.ENVIRONMENT_NAME, raising=False)
    other_mode = next(item for item in profile.REPORT_MODES if item != mode)
    for expected in (None, other_mode):
        with pytest.raises(tool.WindowsToolRefused):
            launcher.configure_process(path, expected_mode=expected)
    read_settings.assert_not_called()
    assert profile.ENVIRONMENT_NAME not in os.environ


def test_report63_preflight_rejects_token_from_retained_queue(monkeypatch, tmp_path):
    from app.database import native_pg_tls_v1 as tls
    from app.trade_evidence import native_private_root_v2 as private
    from app.trade_evidence import notion_binding

    queue = tmp_path / "queue"
    settings = configuration.Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://writer@localhost:5432/ctcc",
        okx_demo_native_custody_database_url="postgresql+asyncpg://custody@localhost:5432/ctcc",
        okx_demo_native_frame_reader_database_url="postgresql+asyncpg://reader@localhost:5432/ctcc",
        submission_outbox_root=str(queue),
        notion_outbox_root=str(queue),
        notion_outbox_destination_file=str(tmp_path / "destination.json"),
        notion_outbox_token_file=str(queue / "token"),
    )
    monkeypatch.setattr(
        tls, "configured_native_pg_tls_context_v1", Mock(return_value=object())
    )
    monkeypatch.setattr(
        private, "require_private_evidence_base_v2", Mock(return_value=queue)
    )
    token_reader = Mock(
        side_effect=AssertionError("token must not be read from the queue")
    )
    monkeypatch.setattr(notion_binding, "load_private_token", token_reader)
    with pytest.raises(tool.WindowsToolRefused):
        profile.verify_report63_paths(settings)
    token_reader.assert_not_called()


@pytest.mark.parametrize(("resolve", "exit_code"), [(False, 0), (True, 3)])
def test_packaged_configuration_recovery_holds_runtime_lock_and_preserves_exit_code(
    tmp_path, monkeypatch, capsys, resolve, exit_code
):
    from scripts import recover_native_demo_leverage_0061_v1 as recovery

    source = tmp_path / "source"
    intent = "1" * 64
    doc = document("demo-recovery", package_root=str(tmp_path))
    monkeypatch.setattr(launcher, "configure_process", Mock(return_value=doc))
    monkeypatch.setattr(tool, "_SOURCE", source)
    monkeypatch.setattr(
        launcher.sys, "executable", str(tmp_path / "runtime/Scripts/python.exe")
    )
    monkeypatch.setattr(launcher.sys, "prefix", str(tmp_path / "runtime"))
    dependencies = Mock()
    monkeypatch.setattr(tool, "verify_dependencies", dependencies)
    monkeypatch.setattr(launcher, "build_tool", Mock(side_effect=AssertionError))

    def recover(args):
        dependencies.assert_called_once_with(tmp_path)
        with pytest.raises(OSError), launcher.runtime_lock(tmp_path):
            pytest.fail("configuration recovery did not hold the runtime lock")
        assert args == ["--intent-id", intent] + (["--resolve"] if resolve else [])
        return exit_code

    run = Mock(side_effect=recover)
    monkeypatch.setattr(recovery, "main", run)
    arguments = [
        "--profile",
        str(tmp_path / "private.json"),
        "--configuration-intent-id",
        intent,
    ]
    if resolve:
        arguments.append("--resolve-configuration")
    assert launcher.main(arguments) == exit_code
    run.assert_called_once()
    launcher.build_tool.assert_not_called()
    assert capsys.readouterr().out == ""


@pytest.mark.parametrize(
    ("profile_mode", "arguments"),
    [
        ("demo-recovery", ["--check", "--resolve-configuration"]),
        ("demo-recovery", ["--configuration-intent-id", "not-an-intent"]),
        (
            "demo-recovery",
            ["--configuration-intent-id", "a" * 64, "--desktop-readiness-stdin"],
        ),
        ("demo", ["--configuration-intent-id", "a" * 64]),
        ("analysis", ["--configuration-intent-id", "a" * 64]),
        ("live", ["--configuration-intent-id", "a" * 64]),
    ],
)
def test_configuration_recovery_refuses_wrong_action_or_profile(
    tmp_path, monkeypatch, capsys, profile_mode, arguments
):
    monkeypatch.setattr(
        launcher, "configure_process", lambda _, **_expected: document(profile_mode)
    )
    verify = Mock(side_effect=AssertionError)
    monkeypatch.setattr(tool, "verify_dependencies", verify)
    assert launcher.main(["--profile", str(tmp_path / "private.json"), *arguments]) == 1
    verify.assert_not_called()
    assert json.loads(capsys.readouterr().out)["status"] == "REFUSED"


@pytest.fixture
def installed_demo_diagnostic(tmp_path, monkeypatch):
    from scripts import check_okx_demo_connection as diagnostic

    source = tmp_path / "source"
    path = tmp_path / "tool-profile.json"
    doc = document(
        "demo",
        schema=profile.SCHEMA,
        package_root=str(tmp_path),
        package_identity_sha256="a" * 64,
    )
    doc["settings"].update(
        okx_demo_api_key="synthetic-selected-demo-key",
        okx_demo_api_secret="synthetic-selected-demo-secret",
        okx_demo_api_passphrase="synthetic-selected-demo-phrase",
    )
    path.write_bytes(tool.canonical(doc))
    monkeypatch.setattr(tool, "_SOURCE", source)
    monkeypatch.setattr(profile, "__file__", str(source / "app/config/profile.py"))
    monkeypatch.setattr(profile, "_private", Path.read_bytes)
    monkeypatch.setattr(
        launcher.sys, "executable", str(tmp_path / "runtime/Scripts/python.exe")
    )
    monkeypatch.setattr(launcher.sys, "prefix", str(tmp_path / "runtime"))
    monkeypatch.setenv(profile.ENVIRONMENT_NAME, str(tmp_path / "other.json"))
    monkeypatch.setenv("OKX_DEMO_API_KEY", "synthetic-inherited-demo-key")
    verify_source = Mock()
    verify_dependencies = Mock()
    build_app = Mock(side_effect=AssertionError("diagnostic must not build the app"))
    signed_read = AsyncMock()
    client = Mock(
        return_value=SimpleNamespace(
            pinned_read_session=nullcontext, account_config_selector_v2=signed_read
        )
    )
    ambient_settings = Mock(
        side_effect=AssertionError("diagnostic must use the selected profile")
    )
    monkeypatch.setattr(tool, "verify", verify_source)
    monkeypatch.setattr(tool, "verify_dependencies", verify_dependencies)
    monkeypatch.setattr(launcher, "build_tool", build_app)
    monkeypatch.setattr(diagnostic, "OkxDemoPrivateRestClient", client)
    monkeypatch.setattr(diagnostic, "get_settings", ambient_settings)
    yield SimpleNamespace(
        path=path,
        doc=doc,
        arguments=["--profile", str(path), "--check-demo-connection"],
        verify_source=verify_source,
        verify_dependencies=verify_dependencies,
        client=client,
        signed_read=signed_read,
        auth_error=diagnostic.OkxPrivateApiError,
    )
    build_app.assert_not_called()
    ambient_settings.assert_not_called()


@pytest.mark.parametrize(
    ("field", "duplicate"),
    [
        (b'"mode":', b'"mode":"live",'),
        (b'"port":', b'"port":NaN,'),
        (b'"port":', b'"port":Infinity,'),
        (b'"okx_demo_api_key":', b'"okx_demo_api_key":"other",'),
    ],
)
def test_ambiguous_profile_refuses_before_demo_read(
    installed_demo_diagnostic, capsys, field, duplicate
):
    diagnostic = installed_demo_diagnostic
    raw = diagnostic.path.read_bytes()
    diagnostic.path.write_bytes(raw.replace(field, duplicate + field, 1))
    with pytest.raises(tool.WindowsToolRefused):
        profile.read_profile(diagnostic.path)
    assert launcher.main(diagnostic.arguments) == 1
    assert json.loads(capsys.readouterr().out)["status"] == "REFUSED"
    diagnostic.verify_source.assert_not_called()
    diagnostic.client.assert_not_called()
    diagnostic.signed_read.assert_not_awaited()


def test_demo_diagnostic_accepts_formatted_private_profile(installed_demo_diagnostic):
    diagnostic = installed_demo_diagnostic
    raw = json.dumps(diagnostic.doc, indent=2).encode("utf-8")
    diagnostic.path.write_bytes(raw)
    selected, document, root = launcher._installed_demo_profile(diagnostic.path)
    assert (
        selected == raw
        and document == diagnostic.doc
        and root == diagnostic.path.parent
    )
    diagnostic.client.assert_not_called()


@pytest.mark.parametrize("okx_code", [None, "50110"])
def test_installed_demo_diagnostic_is_bound_to_verified_profile_and_never_starts_app(
    installed_demo_diagnostic, tmp_path, capsys, okx_code
):
    diagnostic = installed_demo_diagnostic

    def read_config():
        diagnostic.verify_source.assert_called_once_with(tmp_path, "a" * 64)
        diagnostic.verify_dependencies.assert_called_once_with(tmp_path)
        with pytest.raises(OSError), launcher.runtime_lock(tmp_path):
            pytest.fail("diagnostic did not hold the runtime lock")
        settings = diagnostic.client.call_args.kwargs["settings"]
        assert settings.okx_demo_api_key.get_secret_value() == (
            "synthetic-selected-demo-key"
        )
        assert settings.okx_demo_rest_base_url == "https://openapi.okx.com"
        assert settings.okx_demo_read_max_retries == 0
        assert not settings.okx_demo_allow_order_writes
        assert not settings.okx_demo_auto_execution
        assert settings.ctcc_native_pg_tls_ca_sha256 == ""
        if okx_code:
            raise diagnostic.auth_error("private provider IP 8.8.4.4", code=okx_code)
        return SimpleNamespace(
            data=(
                {
                    "uid": "414141",
                    "mainUid": "818181",
                    "ip": "8.8.4.4",
                    "perm": "read_only,trade",
                },
            )
        )

    diagnostic.signed_read.side_effect = read_config
    assert launcher.main(diagnostic.arguments) == (1 if okx_code else 0)
    diagnostic.signed_read.assert_awaited_once_with()
    output = capsys.readouterr()
    assert output.err == ""
    assert all(
        text not in output.out
        for text in (
            "8.8.4.4",
            "414141",
            "818181",
            "synthetic-selected-demo",
            str(tmp_path),
        )
    )
    result = json.loads(output.out)
    assert result["status"] == (
        "IP_NOT_WHITELISTED" if okx_code else "SIGNED_CONFIG_OBSERVED"
    )
    assert result.get("okx_code") == okx_code
    assert result["source_verified"] is result["registered_site_verified"] is False
    assert result["account_complete"] is result["execution_authority"] is False
    assert result["order_writes"] == 0
    if okx_code:
        assert "api_key_policy" not in result
    else:
        assert result["api_key_policy"]["current_egress_ip_verified"] is False


@pytest.mark.parametrize("profile_mode", ["analysis", "demo-recovery", "live"])
def test_installed_demo_diagnostic_refuses_other_profiles_before_network(
    installed_demo_diagnostic, capsys, profile_mode
):
    diagnostic = installed_demo_diagnostic
    diagnostic.doc["mode"] = profile_mode
    diagnostic.doc["settings"] = document()["settings"]
    diagnostic.path.write_bytes(tool.canonical(diagnostic.doc))
    assert launcher.main(diagnostic.arguments) == 1
    diagnostic.verify_dependencies.assert_not_called()
    diagnostic.client.assert_not_called()
    assert json.loads(capsys.readouterr().out)["status"] == "REFUSED"


def test_installed_demo_diagnostic_withholds_result_if_profile_changes_during_read(
    installed_demo_diagnostic, capsys
):
    diagnostic = installed_demo_diagnostic

    def replaced_profile():
        diagnostic.doc["settings"]["okx_demo_api_key"] = "synthetic-replacement-key"
        diagnostic.path.write_bytes(tool.canonical(diagnostic.doc))
        raise diagnostic.auth_error("private provider IP", code="50110")

    diagnostic.signed_read.side_effect = replaced_profile
    assert launcher.main(diagnostic.arguments) == 1
    diagnostic.signed_read.assert_awaited_once_with()
    assert json.loads(capsys.readouterr().out)["status"] == "REFUSED"


@pytest.mark.parametrize("expected_mode", ["demo", "live"])
@pytest.mark.parametrize(
    ("flag", "entrypoint", "status"),
    [
        (
            "--observe-demo-current-account",
            "observe_installed_current_account_0058_v1",
            "CURRENT_ACCOUNT_SOURCE_OBSERVED",
        ),
        (
            "--bootstrap-demo-history",
            "bootstrap_installed_demo_history_0058_v1",
            "MEASURED_HISTORY_GENESIS_OBSERVED",
        ),
        (
            "--verify-demo-history-genesis",
            "verify_installed_demo_history_genesis_0058_v1",
            "MEASURED_HISTORY_GENESIS_READBACK_VERIFIED",
        ),
    ],
)
def test_installed_demo_observation_uses_the_selected_profile_under_lock(
    installed_demo_diagnostic,
    monkeypatch,
    tmp_path,
    capsys,
    expected_mode,
    flag,
    entrypoint,
    status,
):
    from app.config import settings as settings_config
    from app.demo_automation import native_current_source_0056_v1 as source
    from app.demo_automation import native_history_source_0056_v1 as history

    diagnostic = installed_demo_diagnostic
    configure = Mock(return_value=diagnostic.doc)
    settings = profile.build_profile_settings(settings_config.Settings, diagnostic.doc)
    monkeypatch.setattr(launcher, "configure_process", configure)
    monkeypatch.setattr(settings_config, "get_settings", lambda: settings)
    receipt = source.NativeCurrentSource0056ObservationV1(
        "d" * 64, database_head="0058"
    )

    async def do_read(instrument, *, profile, profile_sha256):
        assert instrument == "BTC-USDT-SWAP" and profile == diagnostic.path
        assert profile_sha256 == tool.sha(diagnostic.path.read_bytes())
        with pytest.raises(OSError), launcher.runtime_lock(tmp_path):
            pytest.fail("source observation did not hold the runtime lock")
        return receipt

    read = AsyncMock(side_effect=do_read)
    history_operation = flag != "--observe-demo-current-account"
    monkeypatch.setattr(history if history_operation else source, entrypoint, read)
    result = launcher.main(
        [
            "--profile",
            str(diagnostic.path),
            "--expected-mode",
            expected_mode,
            flag,
            "BTC-USDT-SWAP",
        ]
    )
    output = json.loads(capsys.readouterr().out)
    diagnostic.client.assert_not_called()
    if expected_mode == "demo":
        configure.assert_called_once_with(diagnostic.path, expected_mode="demo")
        diagnostic.verify_source.assert_called_once_with(tmp_path, "a" * 64)
        diagnostic.verify_dependencies.assert_called_once_with(tmp_path)
        read.assert_awaited_once()
        assert result == 0
        assert output == {
            "status": status,
            "database_head": "0058",
            "receipt_sha256": "d" * 64,
            "account_complete": False,
            "execution_authority": False,
            "admission": "DENY",
            **(
                {"history_tail_closed": False, "order_writes": 0}
                if history_operation
                else {}
            ),
        }
    else:
        configure.assert_not_called()
        read.assert_not_awaited()
        assert result == 1 and output["status"] == "REFUSED"


def test_invalid_cli_refusal_does_not_echo_private_values(capsys):
    assert (
        tool.main(
            [
                "verify",
                "--package",
                "synthetic_secret_dsn",
                "--identity-sha256",
                "a" * 64,
            ]
        )
        == 1
    )
    value = capsys.readouterr().out
    assert "synthetic_secret_dsn" not in value
    assert json.loads(value)["status"] == "REFUSED"


def test_unknown_cli_secret_switch_does_not_echo_secret(capsys):
    with pytest.raises(SystemExit) as stopped:
        tool.main(
            [
                "verify",
                "--package",
                "synthetic",
                "--api-token",
                "secret_must_not_escape",
            ]
        )
    assert stopped.value.code == 2
    assert "secret_must_not_escape" not in capsys.readouterr().err


@pytest.mark.parametrize("failure", [False, True])
def test_offline_runtime_install_and_reinstall_preserve_state_with_synthetic_processes(
    tmp_path, monkeypatch, failure
):
    # Controlled process/venv mechanics only; this never installs packages or
    # attests to a usable interpreter, database, accepted release or account.
    import venv

    root = tmp_path / "release"
    (root / "source/requirements").mkdir(parents=True)
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    (wheels / "synthetic.whl").write_bytes(b"synthetic wheel bytes")
    (root / "source" / tool._DEPENDENCIES[1]).write_text(
        json.dumps(
            {
                "packages": [
                    {
                        "filename": "synthetic.whl",
                        "sha256": tool.sha(b"synthetic wheel bytes"),
                    }
                ]
            }
        )
    )
    sentinel = root / "retained-journal.json"
    sentinel.write_text("do not delete")
    monkeypatch.setattr(tool, "verify", lambda *_: {"execution_authority": False})
    monkeypatch.setattr(tool.sys, "platform", "win32")
    created = []

    def create(target):
        created.append(target)
        (target / "Scripts").mkdir(parents=True)
        (target / "Scripts/python.exe").write_bytes(
            b"synthetic interpreter, never executed"
        )

    monkeypatch.setattr(venv, "EnvBuilder", lambda **_: SimpleNamespace(create=create))
    calls = []

    def run(arguments, **keywords):
        calls.append((arguments, keywords))
        return SimpleNamespace(returncode=1 if failure else 0)

    monkeypatch.setattr(tool.subprocess, "run", run)
    monkeypatch.setenv("OKX_DEMO_API_SECRET", "synthetic_must_not_reach_installer")
    if failure:
        with pytest.raises(tool.WindowsToolRefused):
            tool.install_runtime(root, "a" * 64, wheels)
        assert len(calls) == 1
    else:
        assert (
            tool.install_runtime(root, "a" * 64, wheels)["execution_authority"] is False
        )
        assert (
            tool.install_runtime(root, "a" * 64, wheels)["execution_authority"] is False
        )
        assert len(created) == 1 and len(calls) == 4
        arguments, keywords = calls[0]
        assert all(
            flag in arguments
            for flag in ("--isolated", "--no-index", "--no-deps", "--require-hashes")
        )
        assert "OKX_DEMO_API_SECRET" not in keywords["env"]
        assert keywords["stdout"] is subprocess.DEVNULL
        assert "--no-index" in arguments and "--upgrade" not in arguments
    assert sentinel.read_text() == "do not delete"
    assert "synthetic_must_not_reach_installer" not in str(calls)
    assert os.environ["OKX_DEMO_API_SECRET"] == "synthetic_must_not_reach_installer"


@pytest.mark.parametrize(
    "fault", [None, "schema", "mode", "unknown_setting", "live_runtime", "token"]
)
def test_private_document_closed_field_parser_with_explicit_synthetic_permissions(
    monkeypatch, tmp_path, fault
):
    # Private ACL and source verification are separately negative-tested. This
    # controlled parser fixture supplies DATA only, no database/source owner.
    module_path = tmp_path / "package/source/app/config/windows_tool_profile_0058_v1.py"
    monkeypatch.setattr(profile, "__file__", str(module_path))
    data = {
        "schema": profile.SCHEMA,
        "package_root": str(tmp_path / "package"),
        "package_identity_sha256": "a" * 64,
        **document(),
    }
    if fault == "schema":
        data["schema"] = "ctcc.native_only.db0056_deployment_descriptor.inert.v1"
    elif fault == "mode":
        data["mode"] = "legacy_live"
    elif fault == "unknown_setting":
        data["settings"]["live_trading"] = True
    elif fault == "live_runtime":
        data["live_runtime"] = {"path": "synthetic", "sha256": "a" * 64}
    elif fault == "token":
        data["settings"]["api_token"] = "short"
    raw = tool.canonical(data)
    monkeypatch.setattr(profile, "_private", lambda _: raw)
    calls = []
    monkeypatch.setattr(tool, "verify", lambda *args: calls.append(args))
    if fault is not None:
        with pytest.raises(tool.WindowsToolRefused):
            profile.read_profile(tmp_path / "private/profile.json")
    else:
        assert profile.read_profile(tmp_path / "private/profile.json") == data
        assert calls == [(tmp_path / "package", "a" * 64)]
