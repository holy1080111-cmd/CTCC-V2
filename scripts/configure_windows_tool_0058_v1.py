"""Local interactive private setup. No secret argument or secret stdout exists."""

from __future__ import annotations

import asyncio
import ctypes
import getpass
import re
import secrets
import sys
import warnings
from pathlib import Path, PosixPath, WindowsPath
from uuid import uuid4

from app.config.windows_tool_profile_0058_v1 import REPORT_MODES
from scripts import local_analysis_private_dir as acl
from scripts import windows_tool_0058_v1 as package

_DEMO_CREDENTIAL_PROMPTS = (
    ("okx_demo_api_key", "Demo API key"),
    ("okx_demo_api_secret", "Demo API secret"),
    ("okx_demo_api_passphrase", "Demo API passphrase"),
)


def create_private_root():
    """Apply the reviewed owner/System-only ACL only to one NEW tool leaf."""
    package.need(sys.platform == "win32")
    base = (Path.home() / "AppData/Local").absolute()
    package._directory(base)
    kernel, security = acl.api()
    filesystem = ctypes.create_unicode_buffer(32)
    package.need(
        kernel.GetDriveTypeW(base.anchor) == 3
        and bool(
            kernel.GetVolumeInformationW(
                base.anchor, None, 0, None, None, None, filesystem, len(filesystem)
            )
        )
        and filesystem.value == "NTFS"
    )
    user = acl.current_user(kernel, security)
    package.need(user != "S-1-5-18")
    path = base / ("ctcc-tool-" + uuid4().hex)
    descriptor = ctypes.c_void_p()
    package.need(
        bool(
            security.ConvertStringSecurityDescriptorToSecurityDescriptorW(
                f"O:{user}D:P(A;OICI;FA;;;SY)(A;OICI;FA;;;{user})",
                1,
                ctypes.byref(descriptor),
                None,
            )
        )
    )
    try:
        attributes = acl._SecurityAttributes(
            ctypes.sizeof(acl._SecurityAttributes), descriptor, False
        )
        package.need(bool(kernel.CreateDirectoryW(str(path), ctypes.byref(attributes))))
    finally:
        kernel.LocalFree(descriptor)
    acl.verify_acl(kernel, security, path, user)
    package.need(not any(path.iterdir()))
    return path


def _secret(label):
    value = getpass.getpass(label + "（不顯示）：")
    package.need(
        bool(value) and len(value) <= 8192 and "\n" not in value and "\r" not in value
    )
    return value


def _path(label):
    path = Path(input(label + "：")).absolute()
    package.need(path.resolve(strict=True) == path)
    return path


def _new_private_evidence_directory(root, name):
    from app.trade_evidence import storage
    from app.trade_evidence.native_private_root_v2 import (
        mkdir_private_evidence_child_v2,
    )

    package.need(type(root) in (PosixPath, WindowsPath))
    hold_root = (
        storage._windows_root if sys.platform == "win32" else storage._posix_root
    )
    with hold_root(storage._root_path(root)) as directory:
        mkdir_private_evidence_child_v2(directory, name)
    return root / name


def _new_notion_outbox(root):
    return _new_private_evidence_directory(root, "notion-outbox")


def _existing_notion_locators():
    destination_file = _path("既有 Notion 目的地設定檔路徑")
    expected = input("這份目的地設定檔已核對的 SHA256：").strip().lower()
    package.need(re.fullmatch(r"[a-f0-9]{64}", expected) is not None)
    token_file = _path("既有 Notion 權杖檔路徑（不是權杖內容）")
    package.need(destination_file != token_file)
    from app.trade_evidence import notion_binding as binding
    from app.trade_evidence import storage

    # Close each private-file lease before the next independent read; the
    # destination and token may share one protected parent on Windows.
    with binding.private_file(destination_file) as fd:
        raw = storage._read_fd(fd, 16384)
    package.need(package.sha(raw) == expected)
    # This frozen model verifies exactly four distinct property IDs/names and
    # their title/rich_text roles. The independent worker must verify real GET
    # binding afresh when it is explicitly activated.
    binding.load_destination(destination_file, expected)
    binding.load_private_token(token_file)
    return {
        "notion_outbox_destination_file": str(destination_file),
        "notion_outbox_destination_sha256": expected,
        "notion_outbox_token_file": str(token_file),
    }


def _link_existing_notion(values, root):
    """Configure only a new Demo profile. Setup itself never starts a worker."""
    values.update(notion_outbox_enabled=False, submission_outbox_enabled=False)
    selected = input(
        "Demo 報表：1 關閉（預設），2 僅連結 Notion，"
        "3 啟用本機佇列，4 啟用本機佇列及 Notion 同步："
    ).strip()
    package.need(selected in ("", "1", "2", "3", "4"))
    if selected in ("", "1"):
        return
    locators = _existing_notion_locators() if selected in ("2", "4") else {}
    outbox = _new_notion_outbox(root)
    package.need(outbox == root / "notion-outbox")
    if selected in ("3", "4"):
        from app.trade_evidence.native_private_root_v2 import (
            require_private_evidence_base_v2,
        )

        package.need(require_private_evidence_base_v2(str(outbox)) == outbox)
        package.need(not any(outbox.iterdir()))
        if selected == "4":
            package.need(
                all(
                    not Path(locators[key]).is_relative_to(outbox)
                    for key in (
                        "notion_outbox_destination_file",
                        "notion_outbox_token_file",
                    )
                )
            )
    values.update(
        **locators,
        submission_outbox_root=str(outbox),
        submission_outbox_enabled=selected in ("3", "4"),
        notion_outbox_enabled=selected == "4",
    )
    if locators:
        values["notion_outbox_root"] = str(outbox)
    print("報表設定只套用於新設定檔。啟動 Demo 後才會執行已選的報表功能。")


def _stopped_report_settings(mode):
    from app.trade_evidence.native_private_root_v2 import (
        require_private_evidence_base_v2,
    )

    head = mode.removeprefix("report-")
    values = {
        name: _secret(f"DB{head} 限權 {role} 角色連線")
        for name, role in (
            ("database_url", "writer"),
            ("okx_demo_native_custody_database_url", "custody"),
            ("okx_demo_native_frame_reader_database_url", "frame-reader"),
        )
    }
    ca_file = _path("已核對的 PostgreSQL CA 檔案")
    ca_sha256 = input("已獨立核對的 CA SHA256：").strip().lower()
    values.update(
        ctcc_native_pg_tls_ca_file=str(ca_file),
        ctcc_native_pg_tls_ca_sha256=ca_sha256,
        submission_outbox_root=str(_path("既有報告佇列目錄")),
    )
    require_private_evidence_base_v2(values["submission_outbox_root"])
    values.update(_existing_notion_locators())
    return values


def _configure_paper(package_root, identity, port):
    from app.config.windows_tool_profile_0058_v1 import _private
    from scripts.run_paper58_owned_v1 import (
        _PROFILE_FILE,
        _SCHEMA,
        _SECRET_FILES,
        _read_secrets,
        _require_closed_environment,
        _require_installed_runtime,
        _require_pg_inputs,
        _secret_text,
    )

    _require_closed_environment()
    _require_installed_runtime(package_root)
    owner_url = _secret("Paper 專用 PostgreSQL 管理角色連線")
    actor_url = _secret("Paper 專用 PostgreSQL 限權角色連線")
    ca_file = _path("Paper 專用 PostgreSQL CA 檔案")
    ca_sha256 = input("已獨立核對的 CA SHA256：").strip().lower()
    _require_pg_inputs(owner_url, actor_url, ca_file, ca_sha256)
    values = {
        "api_token_file": secrets.token_urlsafe(48),
        "owner_database_url_file": owner_url,
        "actor_database_url_file": actor_url,
    }
    encoded = {key: value.encode("utf-8") for key, value in values.items()}
    package.need(
        all(_secret_text(data) == values[key] for key, data in encoded.items())
    )
    root = create_private_root()
    profile = root / _PROFILE_FILE
    document = {
        "schema": _SCHEMA,
        "package_root": str(package_root),
        "package_identity_sha256": identity,
        "port": port,
        "ca_file": str(ca_file),
        "ca_sha256": ca_sha256,
        "secret_files_sha256": {},
    }
    for key, name in _SECRET_FILES.items():
        data = encoded[key]
        path = root / name
        package._new(path, data)
        document[key] = str(path)
        document["secret_files_sha256"][key] = package.sha(data)
    exact = package.canonical(document)
    package.need(_read_secrets(profile, document, _private) == values)
    package._new(profile, exact)
    package.need(_private(profile) == exact)
    print(
        package.canonical(
            {
                "status": "PRIVATE_PAPER_CONFIGURATION_CREATED",
                "profile_file": str(profile),
                "token_file": document["api_token_file"],
                "dashboard_url": f"http://127.0.0.1:{port}/dashboard/local-analysis",
                "database_observed": False,
                "execution_authority": False,
            }
        ).decode()
    )
    return profile


def _require_interactive_setup(mode, port):
    package.need(
        mode in ("analysis", "demo", "demo-recovery", "live", "paper", *REPORT_MODES)
        and type(port) is int
        and 1024 <= port <= 65535
    )
    package.need(sys.stdin.isatty() and sys.stderr.isatty())


def _check_prompted_demo_connection(package_root, identity, mode, port):
    from scripts.check_okx_demo_connection import _STOPPED, check_demo_connection

    try:
        from app.config.settings import Settings
        from app.config.windows_tool_profile_0058_v1 import build_profile_settings
        from scripts.launch_windows_tool_0058_v1 import (
            _require_installed_runtime,
            runtime_lock,
        )

        package.need(mode == "demo")
        _require_interactive_setup(mode, port)
        package._directory(package_root)
        # Installation creates this lock. Hold it while prompting and reading.
        package.need(
            package.regular(package_root / "runtime-operation.lock", 1) == b"0"
        )
        with runtime_lock(package_root):
            package.verify(package_root, identity)
            _require_installed_runtime({"package_root": str(package_root)})
            with warnings.catch_warnings(
                action="error", category=getpass.GetPassWarning
            ):
                values = {
                    name: _secret(label) for name, label in _DEMO_CREDENTIAL_PROMPTS
                }
            settings = build_profile_settings(
                Settings, {"mode": "demo-recovery", "port": port, "settings": values}
            )
            result = asyncio.run(
                check_demo_connection(settings=settings, include_key_policy=True)
            )
    except (Exception, KeyboardInterrupt, asyncio.CancelledError):  # noqa: BLE001 -- never reveal input or provider details.
        result = {**_STOPPED, "status": "CHECK_UNAVAILABLE"}
    print(package.canonical(result).decode("ascii"), flush=True)
    return 0 if result["status"] == "SIGNED_CONFIG_OBSERVED" else 1


def configure(package_root, identity, mode, port):
    package.verify(package_root, identity)
    package.need(package_root / "source" == package._SOURCE)
    package.verify_dependencies(package_root)
    _require_interactive_setup(mode, port)
    if mode == "paper":
        return _configure_paper(package_root, identity, port)

    from app.config.settings import NATIVE_DEMO_RISK_PRESET_V1, Settings
    from app.config.windows_tool_profile_0058_v1 import (
        _LIVE_ORIGINS,
        DEMO_RISK_PRESET_KEY,
        SCHEMA,
        _private,
        build_profile_settings,
        verify_live_profile_binding,
    )

    if mode in REPORT_MODES:
        values = _stopped_report_settings(mode)
        root = None
    else:
        root = None if mode == "live" else create_private_root()
        values = {"api_token": secrets.token_urlsafe(48)}
    runtime = None
    if mode in ("demo", "demo-recovery"):
        for name, label in (
            ("database_url", "Demo 限權寫入角色連線"),
            ("okx_demo_native_custody_database_url", "Demo custody 角色連線"),
            ("okx_demo_native_frame_reader_database_url", "Demo frame-reader 角色連線"),
            *_DEMO_CREDENTIAL_PROMPTS,
        ):
            values[name] = _secret(label)
        ca = _path("已核對的 PostgreSQL CA 檔案")
        values["ctcc_native_pg_tls_ca_file"] = str(ca)
        values["ctcc_native_pg_tls_ca_sha256"] = package.sha(package.regular(ca, 65536))
        evidence = _new_private_evidence_directory(root, "demo-evidence")
        values["okx_demo_native_evidence_root"] = str(evidence)
        # Native Control config/qualification owns risk, not legacy score or
        # continuous scheduler switches. Defaults stay conservative and OFF.
        values["okx_demo_allowed_symbols"] = "BTC-USDT-SWAP,ETH-USDT-SWAP"
        values["okx_demo_scan_symbols"] = values["okx_demo_allowed_symbols"]
        if mode == "demo":
            selected_profile = input(
                "Demo 策略設定：1 標準，2 加入 HighVol Momentum（預設 1）："
            ).strip()
            package.need(selected_profile in ("", "1", "2"))
            values["ctcc_demo_high_vol_momentum_v2"] = selected_profile == "2"
            values[DEMO_RISK_PRESET_KEY] = NATIVE_DEMO_RISK_PRESET_V1
            print(
                "風控設定最多 2 個部位。原生資格採用動態槓桿，既有交易節流維持原設定。"
            )
            print("策略設定只會寫入新設定檔；仍需完整對帳、空倉檢查與人工啟動。")
            _link_existing_notion(values, root)
    if mode == "live":
        print("Live 預設關閉。尚未配置專用 Live 角色及金鑰時，直接按 Enter。")
        print("原生開倉及啟用前檢查目前支援 Global。EEA 設定可用於受控復原。")
        filename = input("已審核的 Live 私人 runtime 設定檔路徑（可空白）：")
        runtime_raw = None
        if filename:
            path = Path(filename).absolute()
            runtime_raw = _private(path)
            runtime = {"path": str(path), "sha256": package.sha(runtime_raw)}
            for name, label in (
                ("okx_live_api_key", "Live API key"),
                ("okx_live_api_secret", "Live API secret"),
                ("okx_live_api_passphrase", "Live API passphrase"),
                ("okx_live_expected_uid", "Live exact account UID"),
                ("okx_live_expected_main_uid", "Live main UID"),
            ):
                values[name] = _secret(label)
            region = input("Live 註冊區域 global / eea：")
            package.need(region in _LIVE_ORIGINS)
            values["okx_live_rest_base_url"] = _LIVE_ORIGINS[region]
        verify_live_profile_binding(values, runtime_raw)
    document = {
        "schema": SCHEMA,
        "package_root": str(package_root),
        "package_identity_sha256": identity,
        "mode": mode,
        "port": port,
        "settings": values,
        "live_runtime": runtime,
    }
    # Validation only. This does not import a runtime, create a database engine,
    # open an account, initialize counters, recover, clear a stop or grant Arm.
    settings = build_profile_settings(Settings, document)
    if mode in REPORT_MODES:
        from app.config.windows_tool_profile_0058_v1 import verify_report63_paths

        verify_report63_paths(settings)
    if mode in (*REPORT_MODES, "live"):
        root = create_private_root()
    profile = root / "tool-profile.json"
    package._new(profile, package.canonical(document))
    result = {
        "status": "PRIVATE_CONFIGURATION_CREATED",
        "profile_file": str(profile),
        "token_printed": False,
        "execution_authority": False,
        "database_observed": False,
    }
    if "api_token" in values:
        token_path = root / "api_token"
        package._new(token_path, values["api_token"].encode())
        result["token_file"] = str(token_path)
    print(package.canonical(result).decode())
    return profile


def main(arguments=None):
    parser = package.PrivateParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--identity-sha256", required=True)
    parser.add_argument(
        "--mode",
        required=True,
        choices=("analysis", "demo", "demo-recovery", "live", "paper", *REPORT_MODES),
    )
    parser.add_argument("--port", required=True, type=int)
    parser.add_argument("--check-demo-connection", action="store_true")
    args = parser.parse_args(arguments)
    if args.check_demo_connection:
        return _check_prompted_demo_connection(
            args.package.absolute(), args.identity_sha256, args.mode, args.port
        )
    try:
        configure(args.package.absolute(), args.identity_sha256, args.mode, args.port)
        return 0
    except Exception:  # noqa: BLE001 -- never echo private user input.
        print('{"status":"REFUSED","code":"windows_tool_0058_configuration_refused"}')
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
