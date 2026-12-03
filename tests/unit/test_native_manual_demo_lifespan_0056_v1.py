"""Synthetic startup sequencing; these fixtures grant no runtime authority."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.core import native_manual_demo_lifespan_0056_v1 as manual
from app.domain import native_database_profile_v1 as profiles
from tests.native_role_profile_fixtures_v1 import restricted_roles_fixture


def settings(**changes):
    return SimpleNamespace(
        **(
            dict.fromkeys(manual._DISABLED, False)
            | {
                "ctcc_native_demo_manual_lifespan_0056_v1": True,
                "environment": "production",
                "trading_mode": "okx_demo",
                "web_concurrency": 1,
                "okx_demo_enabled": True,
                "api_token_is_safe": True,
                "okx_demo_allow_order_writes": False,
                "okx_demo_auto_execution": False,
                "okx_ws_enabled": False,
                "submission_outbox_enabled": False,
                "notion_outbox_enabled": False,
                "okx_demo_scan_symbol_list": ["BTC-USDT-SWAP"],
            }
            | changes
        )
    )


@pytest.mark.parametrize("name", manual._DISABLED)
def test_incompatible_subsystem_cannot_start_manual_profile(name):
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        manual.require_manual_demo_settings_0056_v1(settings(**{name: True}))


@pytest.mark.parametrize(
    "change",
    [
        {"ctcc_native_demo_manual_lifespan_0056_v1": False},
        {"environment": "test"},
        {"trading_mode": "live"},
        {"web_concurrency": 2},
        {"okx_demo_enabled": False},
        {"api_token_is_safe": False},
        {"okx_demo_allow_order_writes": None},
        {"okx_demo_auto_execution": 1},
    ],
)
def test_unknown_or_other_environment_denied(change):
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        manual.require_manual_demo_settings_0056_v1(settings(**change))


def test_default_off_writes_can_start_disarmed_manual_control():
    manual.require_manual_demo_settings_0056_v1(settings())


def test_request_owned_ws_capability_does_not_require_a_background_service():
    manual.require_manual_demo_settings_0056_v1(settings(okx_ws_enabled=True))


@pytest.mark.parametrize(
    "name",
    (
        "okx_demo_allow_order_writes",
        "okx_demo_auto_execution",
        "okx_ws_enabled",
        "submission_outbox_enabled",
        "notion_outbox_enabled",
    ),
)
def test_actual59_recovery_only_settings_refuse_every_positive_subsystem(name):
    manual.require_manual_demo_recovery_only_settings_0059_v1(settings())
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        manual.require_manual_demo_recovery_only_settings_0059_v1(
            settings(**{name: True})
        )


@pytest.mark.parametrize(
    "fault", [None, "origin", "credentials", "retry", "instrument", "mixed"]
)
def test_actual_account_restart_settings_accept_only_the_explicit_manual_policy(
    monkeypatch, fault
):
    from app.config import settings as configured
    from app.core import native_account_restart_recovery_0056_v1 as recovery
    from app.demo_automation import native_source_only_v1 as source_only

    config = settings()
    config.okx_demo_credentials_configured = fault != "credentials"
    config.okx_demo_rest_base_url = (
        "https://unexpected.invalid" if fault == "origin" else source_only._ORIGIN
    )
    config.okx_demo_read_max_retries = 1 if fault == "retry" else 0
    config.okx_demo_allowed_symbol_list = ["BTC-USDT-SWAP"]
    if fault == "mixed":
        config.ctcc_native_only_lifespan_v1 = True
    monkeypatch.setattr(configured, "get_settings", lambda: config)

    def readonly_must_not_be_reinterpreted(_instrument):
        raise AssertionError("manual startup used the read-only source policy")

    monkeypatch.setattr(source_only, "_settings", readonly_must_not_be_reinterpreted)
    instrument = "ETH-USDT-SWAP" if fault == "instrument" else "BTC-USDT-SWAP"
    if fault is None:
        assert recovery._configured_restart_settings_0056(instrument) is config
    else:
        with pytest.raises(
            (
                recovery.NativeAccountRestartRecovery0056Error,
                manual.NativeManualDemoStartup0056Error,
            )
        ):
            recovery._configured_restart_settings_0056(instrument)


def lab(monkeypatch, profile=profiles.DB0056):
    from app.config import settings as configured
    from app.core import native_account_restart_recovery_0056_v1 as stop
    from app.core import native_role_witness_0056_v1 as roles
    from app.core import native_startup_candidate_0056_v1 as source
    from app.demo_automation import native_server_selectors_v2 as selectors

    config = settings()
    factory = object()
    chosen = SimpleNamespace(writer_factory=factory)
    seen = []
    witness = restricted_roles_fixture(profile)
    before = manual.original.ExistingControl(7, False, True, True, True)

    async def role_read(*_args, **_kwargs):
        assert _kwargs == {"source": manual._SOURCE, **profiles.arguments(profile)}
        seen.append("roles")
        return witness

    async def account_stop(*_args, **kwargs):
        assert kwargs == {
            "reconcile_only": profile in (profiles.DB0062, profiles.DB0063)
        }
        seen.append("account_stop")
        return stop.NativeAccountRestartRecovery0056V1(
            "STOP_OBSERVED", 9, "a" * 64, database_head=profiles.head(profile)
        )

    async def recover(**kwargs):
        assert kwargs == {"require_existing": True, "expected_revision": 7}
        seen.append("genuine_recover")

    async def inspect_control(_factory):
        return (
            manual.original.ExistingControl(8, False, True, True, True)
            if profile in (profiles.DB0059, profiles.DB0062, profiles.DB0063)
            and "genuine_recover" in seen
            else before
        )

    automation = SimpleNamespace(
        settings=config,
        repository=SimpleNamespace(
            load_state=AsyncMock(
                return_value={
                    "_control_revision": 8,
                    "armed": False,
                    "_restart_latch_required": True,
                    "emergency_stop": True,
                    "locked": True,
                }
            )
        ),
        recover=AsyncMock(side_effect=recover),
        emergency_stop=AsyncMock(),
        status=AsyncMock(
            return_value=SimpleNamespace(
                recovered=True, armed=False, emergency_stop=True
            )
        ),
    )
    dispose = AsyncMock()
    monkeypatch.setattr(configured, "get_settings", lambda: config)
    monkeypatch.setattr(source, "_source_manifest_sha256", lambda _path: "a" * 64)
    monkeypatch.setattr(
        selectors, "select_configured_native_demo_factories_v2", lambda: chosen
    )
    monkeypatch.setattr(
        selectors,
        "_observe_runtime_database_head_v2",
        AsyncMock(return_value=profiles.head(profile)),
    )
    monkeypatch.setattr(selectors, "_dispose_failed_selection_factories_v2", dispose)
    monkeypatch.setattr(
        roles,
        "observe_restricted_native_roles_0056_witness_v1",
        AsyncMock(side_effect=role_read),
    )
    monkeypatch.setattr(
        manual.original,
        "inspect_existing_control",
        AsyncMock(side_effect=inspect_control),
    )
    monkeypatch.setattr(
        stop,
        "recover_configured_account_restart_0056_v1",
        AsyncMock(side_effect=account_stop),
    )
    monkeypatch.setattr(
        stop,
        "recover_configured_account_restart_0059_v1",
        AsyncMock(side_effect=account_stop),
        raising=False,
    )
    monkeypatch.setattr(
        stop,
        "recover_configured_account_restart_0062_v1",
        AsyncMock(side_effect=account_stop),
        raising=False,
    )
    return config, factory, chosen, automation, seen, dispose, roles, stop, source


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "profile",
    (
        profiles.DB0056,
        profiles.DB0057,
        profiles.DB0058,
        profiles.DB0059,
        profiles.DB0062,
        profiles.DB0063,
    ),
)
async def test_original_stop_then_genuine_recovery_and_independent_readback(
    monkeypatch,
    profile,
):
    config, factory, chosen, automation, seen, dispose, *_ = lab(monkeypatch, profile)
    assert await manual.start_manual_demo_0056_v1(
        config, factory, automation
    ) == profiles.head(profile)
    assert seen == ["roles", "account_stop", "genuine_recover", "roles"]
    automation.emergency_stop.assert_not_awaited()
    dispose.assert_awaited_once_with(chosen)


@pytest.mark.asyncio
@pytest.mark.parametrize("unsafe", ["missing_restart_latch", "order_writes_enabled"])
async def test_post_recovery_start_refuses_before_signed_read_or_shared_cas(
    monkeypatch, unsafe
):
    config, factory, chosen, automation, seen, dispose, _, stop, _ = lab(
        monkeypatch, profiles.DB0062
    )
    if unsafe == "missing_restart_latch":
        monkeypatch.setattr(
            manual.original,
            "inspect_existing_control",
            AsyncMock(
                return_value=manual.original.ExistingControl(
                    7, False, True, True, False
                )
            ),
        )
    else:
        config.okx_demo_allow_order_writes = True
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        await manual.start_manual_demo_0056_v1(config, factory, automation)
    assert seen == (["roles"] if unsafe == "missing_restart_latch" else [])
    stop.recover_configured_account_restart_0062_v1.assert_not_awaited()
    automation.recover.assert_not_awaited()
    automation.emergency_stop.assert_not_awaited()
    dispose.assert_awaited_once_with(chosen)


@pytest.mark.asyncio
async def test_actual59_cold_unlatched_control_is_durably_stopped_before_recover(
    monkeypatch,
):
    config, factory, chosen, automation, seen, dispose, *_ = lab(
        monkeypatch, profiles.DB0059
    )
    unlatched = manual.original.ExistingControl(7, False, False, False, False)
    latched = manual.original.ExistingControl(8, False, True, True, True)
    recovered = manual.original.ExistingControl(9, False, True, True, True)

    async def inspect(_factory):
        if "genuine_recover" in seen:
            return recovered
        return latched if "emergency_stop" in seen else unlatched

    async def stop_now():
        seen.append("emergency_stop")

    async def recover(**kwargs):
        assert kwargs == {"require_existing": True, "expected_revision": 8}
        seen.append("genuine_recover")

    monkeypatch.setattr(manual.original, "inspect_existing_control", inspect)
    automation.emergency_stop.side_effect = stop_now
    automation.recover.side_effect = recover
    automation.repository.load_state.return_value["_control_revision"] = 9
    assert await manual.start_manual_demo_0056_v1(config, factory, automation) == "0059"
    assert seen == [
        "roles",
        "account_stop",
        "emergency_stop",
        "genuine_recover",
        "roles",
    ]
    automation.emergency_stop.assert_awaited_once()
    dispose.assert_awaited_once_with(chosen)


@pytest.mark.asyncio
async def test_actual59_unconfirmed_stop_latch_never_reaches_recovery(monkeypatch):
    config, factory, chosen, automation, seen, dispose, *_ = lab(
        monkeypatch, profiles.DB0059
    )
    unlatched = manual.original.ExistingControl(7, False, False, False, False)

    async def inspect(_factory):
        return unlatched

    async def stop_now():
        seen.append("emergency_stop")

    monkeypatch.setattr(manual.original, "inspect_existing_control", inspect)
    automation.emergency_stop.side_effect = stop_now
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        await manual.start_manual_demo_0056_v1(config, factory, automation)
    automation.emergency_stop.assert_awaited_once()
    automation.recover.assert_not_awaited()
    dispose.assert_awaited_once_with(chosen)


@pytest.mark.asyncio
async def test_failed_account_stop_cannot_recover_or_accept_startup(monkeypatch):
    config, factory, chosen, automation, _, dispose, _, stop, _ = lab(monkeypatch)
    monkeypatch.setattr(
        stop,
        "recover_configured_account_restart_0056_v1",
        AsyncMock(side_effect=ValueError("synthetic-private-detail")),
    )
    with pytest.raises(manual.NativeManualDemoStartup0056Error) as caught:
        await manual.start_manual_demo_0056_v1(config, factory, automation)
    assert "synthetic-private-detail" not in str(caught.value)
    automation.recover.assert_not_awaited()
    dispose.assert_awaited_once_with(chosen)


@pytest.mark.asyncio
async def test_recovery_revision_mismatch_refuses_startup(monkeypatch):
    config, factory, _, automation, _, _, *_ = lab(monkeypatch)
    automation.repository.load_state.return_value["_control_revision"] = 9
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        await manual.start_manual_demo_0056_v1(config, factory, automation)


@pytest.mark.asyncio
async def test_changed_source_after_recovery_refuses_startup(monkeypatch):
    config, factory, _, automation, _, _, _, _, source = lab(monkeypatch)
    values = iter(("a" * 64, "b" * 64))
    monkeypatch.setattr(source, "_source_manifest_sha256", lambda _path: next(values))
    with pytest.raises(manual.NativeManualDemoStartup0056Error):
        await manual.start_manual_demo_0056_v1(config, factory, automation)


@pytest.mark.asyncio
async def test_cancellation_preserved_when_disposal_also_fails(monkeypatch):
    config, factory, _, automation, _, dispose, _, stop, _ = lab(monkeypatch)
    monkeypatch.setattr(
        stop,
        "recover_configured_account_restart_0056_v1",
        AsyncMock(side_effect=asyncio.CancelledError()),
    )
    dispose.side_effect = ValueError("synthetic-disposal-detail")
    with pytest.raises(asyncio.CancelledError):
        await manual.start_manual_demo_0056_v1(config, factory, automation)
