"""Private exact-source Windows profile; an inert configuration, never a permit."""

from __future__ import annotations

import os
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path

from pydantic import TypeAdapter, ValidationError

from app.config.settings import NATIVE_DEMO_RISK_PRESET_V1
from app.domain.native_live_intent_v1 import Uid
from app.domain.source_primitives import decode, demo_public_v2_route
from scripts import windows_tool_0058_v1 as package

ENVIRONMENT_NAME = "CTCC_WINDOWS_TOOL_CONFIG_FILE"
LIVE_RUNTIME_CONFIG_ENVIRONMENT_NAME = "CTCC_NATIVE_LIVE_RUNTIME_CONFIG_FILE"
LIVE_RUNTIME_SHA256_ENVIRONMENT_NAME = "CTCC_NATIVE_LIVE_RUNTIME_CONFIG_SHA256"
SCHEMA = "ctcc.windows_tool.physical0058.private_profile.v1"
REPORT63_MODE = "report-0063"
REPORT64_MODE = "report-0064"
DEMO_RISK_PRESET_KEY = "ctcc_demo_risk_preset"
REPORT_MODES = (REPORT63_MODE, REPORT64_MODE)
_REPORT_SCOPE = ContextVar("ctcc_windows_report_scope", default=None)
_COMMON = frozenset({"api_token"})
_REPORT_SETTINGS = frozenset(
    {
        "database_url",
        "ctcc_native_pg_tls_ca_file",
        "ctcc_native_pg_tls_ca_sha256",
        "okx_demo_native_custody_database_url",
        "okx_demo_native_frame_reader_database_url",
        "submission_outbox_root",
        "notion_outbox_destination_file",
        "notion_outbox_destination_sha256",
        "notion_outbox_token_file",
    }
)
_DEMO_RECOVERY = frozenset(
    {
        "database_url",
        "ctcc_native_pg_tls_ca_file",
        "ctcc_native_pg_tls_ca_sha256",
        "okx_demo_api_key",
        "okx_demo_api_secret",
        "okx_demo_api_passphrase",
        "okx_demo_native_custody_database_url",
        "okx_demo_native_frame_reader_database_url",
        "okx_demo_native_evidence_root",
        "okx_demo_allowed_symbols",
        "okx_demo_scan_symbols",
    }
)
_DEMO = _DEMO_RECOVERY | frozenset(
    {
        "ctcc_demo_high_vol_momentum_v2",
        DEMO_RISK_PRESET_KEY,
        "submission_outbox_enabled",
        "submission_outbox_root",
        "notion_outbox_enabled",
        "notion_outbox_root",
        "notion_outbox_destination_file",
        "notion_outbox_destination_sha256",
        "notion_outbox_token_file",
    }
)
_LIVE = frozenset(
    {
        "okx_live_api_key",
        "okx_live_api_secret",
        "okx_live_api_passphrase",
        "okx_live_expected_uid",
        "okx_live_expected_main_uid",
        "okx_live_rest_base_url",
    }
)
_LIVE_RUNTIME_SCHEMA = "ctcc.native_live.private_runtime.v1"
_LIVE_ACCOUNT_UID = TypeAdapter(Uid)
_LIVE_ORIGINS = {
    "global": "https://openapi.okx.com",
    "eea": "https://eea.okx.com",
}


def _demo_risk_preset(mode, settings):
    if DEMO_RISK_PRESET_KEY not in settings:
        return None
    preset = settings[DEMO_RISK_PRESET_KEY]
    package.need(
        mode == "demo" and type(preset) is str and preset == NATIVE_DEMO_RISK_PRESET_V1
    )
    return preset


def _private(path):
    from app.trade_evidence.native_private_root_v2 import (
        _windows_private,
        require_private_evidence_base_v2,
    )

    package.need(path.is_absolute() and path.resolve(strict=True) == path)
    package.need(not path.is_relative_to(Path(__file__).resolve().parents[2]))
    require_private_evidence_base_v2(str(path.parent))
    if os.name == "nt":
        _windows_private(path)
    else:
        package.need(
            path.stat().st_uid == os.geteuid() and not path.stat().st_mode & 0o077
        )
    return package.regular(path, 65536)


def verify_live_profile_binding(settings, runtime_raw):
    """Check the local Live account pins and the route selected by the runtime."""
    if runtime_raw is None:
        package.need(not _LIVE.intersection(settings))
        return
    package.need(
        _LIVE.issubset(settings) and all(type(settings[name]) is str for name in _LIVE)
    )
    try:
        _LIVE_ACCOUNT_UID.validate_python(
            settings["okx_live_expected_uid"], strict=True
        )
        _LIVE_ACCOUNT_UID.validate_python(
            settings["okx_live_expected_main_uid"], strict=True
        )
    except ValidationError:
        raise package.WindowsToolRefused(
            "windows_tool_0058_live_binding_refused"
        ) from None
    try:
        runtime = decode(runtime_raw, maximum=65536)
    except Exception:  # noqa: BLE001 -- do not disclose malformed private values.
        raise package.WindowsToolRefused(
            "windows_tool_0058_live_binding_refused"
        ) from None
    package.need(
        type(runtime) is dict
        and runtime.get("schema") == _LIVE_RUNTIME_SCHEMA
        and type(runtime.get("region")) is str
        and settings["okx_live_rest_base_url"] == _LIVE_ORIGINS.get(runtime["region"])
    )


def decode_private_profile(raw: bytes):
    """Reject ambiguous JSON without exposing private input in parser errors."""
    try:
        return decode(raw, maximum=65536)
    except (ValueError, RecursionError):
        raise package.WindowsToolRefused("windows_tool_0058_profile_refused") from None


def read_profile(path):
    """Read back the private file and all public source identity before settings."""
    raw = _private(path)
    document = decode_private_profile(raw)
    package.need(
        type(document) is dict
        and set(document)
        == {
            "schema",
            "package_root",
            "package_identity_sha256",
            "mode",
            "port",
            "settings",
            "live_runtime",
        }
        and document["schema"] == SCHEMA
        and document["mode"]
        in ("analysis", "demo", "demo-recovery", "live", *REPORT_MODES)
        and type(document["port"]) is int
        and 1024 <= document["port"] <= 65535
        and type(document["settings"]) is dict
    )
    root = Path(document["package_root"])
    package.need(
        root.is_absolute() and root / "source" == Path(__file__).resolve().parents[2]
    )
    package.verify(root, document["package_identity_sha256"])
    settings = document["settings"]
    _demo_risk_preset(document["mode"], settings)
    if document["mode"] in REPORT_MODES:
        package.need(set(settings) == _REPORT_SETTINGS)
        package.need(
            all(type(value) is str and bool(value) for value in settings.values())
        )
    else:
        allowed = (
            _COMMON
            | {
                "analysis": frozenset(),
                "demo": _DEMO,
                "demo-recovery": _DEMO_RECOVERY,
                "live": _LIVE,
            }[document["mode"]]
        )
        package.need(set(settings).issubset(allowed) and "api_token" in settings)
        package.need(
            type(settings["api_token"]) is str and len(settings["api_token"]) >= 32
        )
    runtime = document["live_runtime"]
    package.need(runtime is None or document["mode"] == "live")
    runtime_raw = None
    if runtime is not None:
        package.need(type(runtime) is dict and set(runtime) == {"path", "sha256"})
        runtime_raw = _private(Path(runtime["path"]))
        package.need(package.sha(runtime_raw) == runtime["sha256"])
    if document["mode"] == "live":
        verify_live_profile_binding(settings, runtime_raw)
    package.need(_private(path) == raw)
    return document


def _values(settings_type, document):
    """Supply EVERY field at init priority, so no .env or ambient field wins."""
    values = {
        name: field.get_default(call_default_factory=True)
        for name, field in settings_type.model_fields.items()
    }
    package.need(
        all(not field.is_required() for field in settings_type.model_fields.values())
    )
    from app.core.native_only_lifespan import _MUST_BE_FALSE

    values.update(dict.fromkeys(_MUST_BE_FALSE, False))
    values.update(
        environment="production",
        host="127.0.0.1",
        port=document["port"],
        web_concurrency=1,
        log_level="CRITICAL",
        paper_auto_ticks=False,
        paper_persistence_enabled=False,
        paper_auto_execution=False,
        ctcc_native_only_lifespan_v1=False,
        ctcc_native_demo_manual_lifespan_0056_v1=False,
        ctcc_local_analysis_only_v1=False,
        trading_mode="analysis_only",
        okx_public_max_retries=0,
        okx_demo_read_max_retries=0,
        okx_live_read_max_retries=0,
        readiness_require_database=False,
        readiness_require_redis=False,
    )
    if document["mode"] in ("demo", "demo-recovery"):
        execution_enabled = document["mode"] == "demo"
        rest_origin, ws_endpoint, _, _ = demo_public_v2_route("global")
        values.update(
            trading_mode="okx_demo",
            ctcc_native_demo_manual_lifespan_0056_v1=True,
            okx_demo_enabled=True,
            okx_demo_allow_order_writes=execution_enabled,
            okx_demo_auto_execution=execution_enabled,
            okx_ws_enabled=execution_enabled,
            okx_demo_rest_base_url=rest_origin,
            okx_ws_public_url=ws_endpoint,
            okx_demo_max_leverage=20,
        )
    if document["mode"] == "live" and document["live_runtime"] is not None:
        values.update(trading_mode="live", okx_live_enabled=True)
    if document["mode"] in REPORT_MODES:
        values.update(
            submission_outbox_enabled=True,
            notion_outbox_enabled=True,
            notion_outbox_root=document["settings"]["submission_outbox_root"],
        )
    settings = document["settings"]
    preset = _demo_risk_preset(document["mode"], settings)
    package.need("ctcc_native_demo_risk_preset" not in settings)
    values.update(
        {
            name: value
            for name, value in settings.items()
            if name != DEMO_RISK_PRESET_KEY
        }
    )
    if preset is not None:
        values.update(
            ctcc_native_demo_risk_preset=preset, okx_demo_max_open_positions=2
        )
    package.need(set(values) == set(settings_type.model_fields))
    return values


def build_profile_settings(settings_type, document):
    settings = settings_type(_env_file=None, **_values(settings_type, document))
    if settings.ctcc_native_demo_risk_preset is not None:
        from app.trade_qualification.owned_demo_risk_policy import (
            validate_native_risk_preset_v1,
        )

        validate_native_risk_preset_v1(settings)
    return settings


def verify_report63_paths(settings):
    """Validate local custody and TLS routes for either stopped reporting mode."""
    from app.database import native_pg_tls_v1 as tls
    from app.demo_automation.native_server_selectors_v2 import _database_route
    from app.trade_evidence import notion_binding, storage
    from app.trade_evidence.native_private_root_v2 import (
        require_private_evidence_base_v2,
    )

    urls = tuple(
        tls.reviewed_native_pg_tls_route_v1(value)
        for value in (
            settings.database_url,
            settings.okx_demo_native_custody_database_url.get_secret_value(),
            settings.okx_demo_native_frame_reader_database_url.get_secret_value(),
        )
    )
    package.need(
        len({_database_route(url) for url in urls}) == 1
        and len({url.username for url in urls}) == 3
        and settings.submission_outbox_root == settings.notion_outbox_root
        and tls.configured_native_pg_tls_context_v1(
            ca_file=settings.ctcc_native_pg_tls_ca_file,
            ca_sha256=settings.ctcc_native_pg_tls_ca_sha256,
            database_url=settings.database_url,
        )
        is not None
    )
    queue = require_private_evidence_base_v2(settings.submission_outbox_root)
    storage._root_path(queue)
    destination = Path(settings.notion_outbox_destination_file)
    token = Path(settings.notion_outbox_token_file)
    package.need(destination != token and not token.is_relative_to(queue))
    notion_binding.load_destination(
        destination, settings.notion_outbox_destination_sha256
    )
    notion_binding.load_private_token(token)


@contextmanager
def _report_profile_scope(mode):
    """Admit only the exact mode selected by the standalone report launcher."""
    from app.config.settings import get_settings

    package.need(
        _REPORT_SCOPE.get() is None and get_settings.cache_info().currsize == 0
    )
    scope = _REPORT_SCOPE.set(mode)
    try:
        yield
    finally:
        get_settings.cache_clear()
        _REPORT_SCOPE.reset(scope)


def report63_profile_scope():
    return _report_profile_scope(REPORT63_MODE)


def report64_profile_scope():
    return _report_profile_scope(REPORT64_MODE)


def load_settings(settings_type, filename):
    try:
        document = read_profile(Path(filename))
        mode = document["mode"]
        package.need(_REPORT_SCOPE.get() == (mode if mode in REPORT_MODES else None))
        result = build_profile_settings(settings_type, document)
        if document["mode"] in ("demo", "demo-recovery"):
            from app.core.native_manual_demo_lifespan_0056_v1 import (
                require_manual_demo_recovery_only_settings_0059_v1,
                require_manual_demo_settings_0056_v1,
            )

            if document["mode"] == "demo-recovery":
                require_manual_demo_recovery_only_settings_0059_v1(result)
            else:
                require_manual_demo_settings_0056_v1(result)
            package.need(
                result.okx_demo_credentials_configured
                and result.ctcc_native_pg_tls_ca_sha256 != ""
            )
        return result
    except Exception:  # noqa: BLE001 -- a bad private field may contain a secret.
        raise package.WindowsToolRefused("windows_tool_0058_profile_refused") from None
