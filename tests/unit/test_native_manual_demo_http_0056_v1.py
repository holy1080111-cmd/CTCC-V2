"""Actual ASGI surface with inert action handler; no DB or exchange."""

from datetime import UTC, date, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app import main
from app.api import native_manual_demo_http_0056_v1 as manual
from app.api import security
from app.api.routers import demo_automation as demo
from app.demo_automation.native_requests_v2 import (
    PROTECTED_ENTRY_CONFIRMATION_V1,
    NativeDemoNoTradeResultV1,
    NativeDemoProtectedEntryRequestV1,
)
from app.domain.demo_automation import ARM_PHRASE, EXECUTE_PHRASE

TOKEN = "synthetic-local-manual-demo-0056-only-000000"


def app(monkeypatch, *, ready=True, head="0056"):
    config = SimpleNamespace(
        app_name="test",
        app_version="test",
        ctcc_native_only_lifespan_v1=False,
        ctcc_local_analysis_only_v1=False,
        ctcc_native_demo_manual_lifespan_0056_v1=True,
        api_token_value=TOKEN,
        api_token_is_safe=True,
        environment="production",
        trading_mode="okx_demo",
        submission_outbox_enabled=False,
        notion_outbox_enabled=False,
    )
    monkeypatch.setattr(main, "settings", config)
    monkeypatch.setattr(security, "get_settings", lambda: config)
    instance = main._build_app()
    instance.state.native_manual_demo_recovery_confirmed = ready
    instance.state.native_manual_demo_database_head = head if ready else None
    return instance


@pytest.mark.asyncio
async def test_manual_surface_has_only_exact_native_controls(monkeypatch):
    instance = app(monkeypatch)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        assert (await client.get("/readiness")).json()["execution_authority"] is False
        for path in (
            "/docs",
            "/openapi.json",
            "/api/okx-demo/order",
            "/api/demo-automation/start",
            "/api/demo-automation/run-once",
            "/api/demo-automation/clear-emergency-stop",
        ):
            assert (await client.post(path)).status_code == 404
        for path in manual._ROUTES:
            if path.endswith("arm-execute"):
                assert (await client.post(path, json={})).status_code == 401


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("head", "ready", "expected_status"),
    [
        ("0056", True, 409),
        ("0057", True, 200),
        ("0058", True, 200),
        ("0059", True, 200),
        ("0062", True, 409),
        ("0063", True, 409),
        ("0058", False, 503),
    ],
)
async def test_g12_dashboard_and_read_only_route_are_scoped_to_recovered_head(
    monkeypatch, head, ready, expected_status
):
    from app.dashboard import native_manual_demo_0056_v1 as dashboard

    instance = app(monkeypatch, ready=ready, head=head)
    monkeypatch.setattr(
        dashboard,
        "get_settings",
        lambda: SimpleNamespace(
            okx_demo_allowed_symbol_list=["BTC-USDT-SWAP"],
            okx_demo_max_leverage=20,
            okx_demo_max_order_size_contracts=Decimal(1),
            okx_demo_allow_order_writes=False,
            okx_demo_auto_execution=False,
            okx_ws_enabled=False,
        ),
    )
    result = (
        demo.NativeG12EvidenceReadoutV1(
            database_head=head,
            observed_at=datetime(2026, 11, 20, tzinfo=UTC),
            entries=(),
            truncated=False,
        )
        if expected_status == 200
        else None
    )
    readout = AsyncMock(return_value=result)
    monkeypatch.setattr(
        demo.safe_demo_automation, "native_g12_evidence_readout_v1", readout
    )
    path = "/api/demo-automation/native/g12-evidence"
    headers = {"X-CTCC-Token": TOKEN}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        response = await client.get("/dashboard")
        assert response.status_code == (200 if ready else 503)
        assert ('id="loadG12"' in response.text) is (expected_status == 200)
        assert ('id="verifyG12"' in response.text) is (expected_status == 200)
        assert (await client.post(path, headers=headers)).status_code == 405
        if expected_status == 200:
            assert (await client.get(path)).status_code == 401
        readout.assert_not_awaited()
        authenticated = await client.get(path, headers=headers)
    assert authenticated.status_code == expected_status
    if expected_status == 200:
        assert authenticated.headers["cache-control"] == "no-store"
        assert authenticated.json()["execution_authority"] is False
        assert authenticated.json()["order_retry_authority"] is False
        readout.assert_awaited_once_with(
            limit=20, invocation_id=None, attempt_id=None, operator_token=TOKEN
        )
    else:
        readout.assert_not_awaited()


@pytest.mark.asyncio
async def test_unconfirmed_recovery_never_reaches_native_handler(monkeypatch):
    instance = app(monkeypatch, ready=False)
    action = AsyncMock()
    monkeypatch.setattr(demo.safe_demo_automation, "perform_native_action_v2", action)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/demo-automation/native/arm-execute",
            headers={"X-CTCC-Token": TOKEN},
            json={},
        )
    assert response.status_code == 503
    action.assert_not_awaited()


@pytest.mark.asyncio
async def test_same_authenticated_native_request_reaches_original_caller(monkeypatch):
    instance = app(monkeypatch)
    action = AsyncMock(
        return_value={
            "invocation_id": "synthetic",
            "action": "arm_execute",
            "status": "reconciliation_data_hold_retained",
            "classification": "synthetic-no-execution",
        }
    )
    monkeypatch.setattr(demo.safe_demo_automation, "perform_native_action_v2", action)
    body = {
        "instrument_id": "BTC-USDT-SWAP",
        "strategy": "trend_pullback",
        "contracts": "1",
        "leverage": 3,
        "arm_confirmation": ARM_PHRASE,
        "execute_confirmation": EXECUTE_PHRASE,
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        response = await client.post(
            "/api/demo-automation/native/arm-execute",
            headers={"X-CTCC-Token": TOKEN},
            json=body,
        )
    assert response.status_code == 200
    assert response.json()["execution_complete"] is False
    action.assert_awaited_once()
    assert action.await_args.kwargs == {"operator_token": TOKEN}


@pytest.mark.asyncio
async def test_synthetic_http_normal_holding_uses_distinct_model_and_returns_reconcile_id(
    monkeypatch,
):
    instance = app(monkeypatch)
    instance.state.native_manual_demo_database_head = (
        "0058"  # Declared ASGI fixture only.
    )
    action = AsyncMock(
        return_value={
            "invocation_id": "synthetic-http-only",
            "action": "entry_hold",
            "status": "protected_hold",
            "classification": "original_position_protected_hold_retained",
            "reservation_id": "a" * 64,
            "hold_outcome_id": "b" * 64,
            "cleanup_outcome_id": "c" * 64,
        }
    )
    monkeypatch.setattr(demo.safe_demo_automation, "perform_native_action_v2", action)
    body = {
        "instrument_id": "BTC-USDT-SWAP",
        "strategy": "trend_pullback",
        "contracts": "1",
        "leverage": 3,
        "arm_confirmation": ARM_PHRASE,
        "execute_confirmation": EXECUTE_PHRASE,
        "hold_confirmation": PROTECTED_ENTRY_CONFIRMATION_V1,
    }
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        denied = await client.post(
            "/api/demo-automation/native/entry-hold",
            headers={"X-CTCC-Token": TOKEN},
            json={**body, "hold_confirmation": True},
        )
        assert denied.status_code == 422
        action.assert_not_awaited()
        response = await client.post(
            "/api/demo-automation/native/entry-hold",
            headers={"X-CTCC-Token": TOKEN},
            json=body,
        )
    assert response.status_code == 200 and response.json()["reservation_id"] == "a" * 64
    assert (
        response.json()["risk_hold_retained"] is True
        and response.json()["entry_authority_revoked"] is True
    )
    assert response.json()["execution_complete"] is False
    assert type(action.await_args.args[0]) is NativeDemoProtectedEntryRequestV1
    assert action.await_args.kwargs == {"operator_token": TOKEN}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("path", "expected_action"),
    [
        ("/api/demo-automation/native/arm-execute", "arm_execute"),
        ("/api/demo-automation/native/entry-hold", "entry_hold"),
    ],
)
async def test_native_no_trade_response_requires_exact_typed_preledger_result_and_route(
    monkeypatch, path, expected_action
):
    instance = app(monkeypatch, head="0058")
    body = {
        "instrument_id": "BTC-USDT-SWAP",
        "strategy": "trend_pullback",
        "contracts": "1",
        "leverage": 3,
        "arm_confirmation": ARM_PHRASE,
        "execute_confirmation": EXECUTE_PHRASE,
    }
    if expected_action == "entry_hold":
        body["hold_confirmation"] = PROTECTED_ENTRY_CONFIRMATION_V1
    result = NativeDemoNoTradeResultV1(
        invocation_id="a" * 32, action=expected_action, decision="NO_TRADE"
    )
    action = AsyncMock(return_value=result)
    monkeypatch.setattr(demo.safe_demo_automation, "perform_native_action_v2", action)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        response = await client.post(path, headers={"X-CTCC-Token": TOKEN}, json=body)
        assert response.status_code == 200
        assert response.json() == result.model_dump()
        recheck = NativeDemoNoTradeResultV1(
            invocation_id="b" * 32,
            action=expected_action,
            classification="postpublication_recheck_rejected",
            decision="CANCEL",
        )
        action.return_value = recheck
        recheck_response = await client.post(
            path, headers={"X-CTCC-Token": TOKEN}, json=body
        )
        assert recheck_response.status_code == 200
        assert recheck_response.json() == recheck.model_dump()
        action.return_value = recheck.model_copy(update={"decision": "WAIT"})
        invalid_recheck = await client.post(
            path, headers={"X-CTCC-Token": TOKEN}, json=body
        )
        assert invalid_recheck.status_code == 409
        action.return_value = result.model_copy(
            update={
                "action": (
                    "entry_hold" if expected_action == "arm_execute" else "arm_execute"
                )
            }
        )
        wrong_action = await client.post(
            path, headers={"X-CTCC-Token": TOKEN}, json=body
        )
        assert wrong_action.status_code == 409
        action.return_value = result.model_dump()
        untyped = await client.post(path, headers={"X-CTCC-Token": TOKEN}, json=body)
        assert untyped.status_code == 409


def test_manual_and_monitor_profiles_cannot_be_combined(monkeypatch):
    instance = app(monkeypatch)
    assert instance is not None
    main.settings.ctcc_native_only_lifespan_v1 = True
    with pytest.raises(RuntimeError, match="runtime_profile_conflict"):
        main._build_app()


@pytest.mark.asyncio
async def test_manual_lifespan_never_launches_background_ws_or_workers(monkeypatch):
    from app.core import native_manual_demo_lifespan_0056_v1 as startup

    instance = app(monkeypatch, ready=False)
    main.settings.okx_ws_enabled = True
    start = AsyncMock(return_value="0056")
    stop = AsyncMock()
    dispose = AsyncMock()
    background_ws = AsyncMock()
    outbox = AsyncMock()
    monkeypatch.setattr(startup, "start_manual_demo_0056_v1", start)
    monkeypatch.setattr(main.safe_demo_automation, "stop", stop)
    monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=dispose))
    monkeypatch.setattr(main.realtime_client, "start", background_ws)
    monkeypatch.setattr(main.notion_outbox_runtime, "start", outbox)
    async with main.lifespan(instance):
        assert instance.state.native_manual_demo_recovery_confirmed is True
        start.assert_awaited_once_with(
            main.settings, main.AsyncSessionFactory, main.safe_demo_automation
        )
    assert instance.state.native_manual_demo_recovery_confirmed is False
    stop.assert_awaited_once()
    dispose.assert_awaited_once()
    background_ws.assert_not_awaited()
    outbox.assert_not_awaited()


@pytest.mark.asyncio
async def test_actual59_manual_http_is_authenticated_recovery_only(monkeypatch):
    """ASGI only: synthetic handler cannot attest a DB or an exchange account."""
    instance = app(monkeypatch, head="0059")
    recovery = AsyncMock(
        return_value={
            "invocation_id": "synthetic-recovery-only",
            "reservation_id": "a" * 64,
            "status": "reconciliation_data",
            "classification": "synthetic-unknown-retained",
            "outcome_id": "b" * 64,
            "receipt_sha256": "c" * 64,
            "risk_hold_retained": True,
            "historical_transport_custody_unproven": True,
            "execution_complete": False,
            "execution_authority": False,
            "order_retry_authority": False,
        }
    )
    action = AsyncMock()
    monkeypatch.setattr(
        demo.safe_demo_automation, "reconcile_native_owned_v1", recovery
    )
    monkeypatch.setattr(demo.safe_demo_automation, "perform_native_action_v2", action)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        readiness = await client.get("/readiness")
        assert readiness.status_code == 200
        assert readiness.json() == {
            "status": "MANUAL_DEMO_RECOVERY_READY",
            "database_head": "0059",
            "startup_recovery_confirmed": True,
            "execution_authority": False,
            "recovery_only": True,
        }
        dashboard = await client.get("/")
        assert dashboard.status_code == 200
        assert "<h1>Demo 對帳</h1>" in dashboard.text
        for forbidden_id in (
            "armExecute",
            "entryHold",
            "configureLeverage",
            "clearStop",
            "initializeCounter",
        ):
            assert f'id="{forbidden_id}"' not in dashboard.text
        assert (
            await client.post("/api/demo-automation/native/reconcile", json={})
        ).status_code == 401
        result = await client.post(
            "/api/demo-automation/native/reconcile",
            headers={"X-CTCC-Token": TOKEN},
            json={"reservation_id": "a" * 64},
        )
        assert result.status_code == 200
        assert result.json()["risk_hold_retained"] is True
        assert result.json()["execution_authority"] is False
        for path, method in manual._ROUTES.items():
            if method == "POST" and path not in {
                "/api/demo-automation/stop",
                "/api/demo-automation/emergency-stop",
                "/api/demo-automation/native/reconcile",
            }:
                denied = await client.post(
                    path, headers={"X-CTCC-Token": TOKEN}, json={}
                )
                assert denied.status_code == 409, path
                assert denied.json()["detail"] == "native_manual_demo_recovery_only"
        for path in (
            "/api/demo-automation/start",
            "/api/demo-automation/run-once",
            "/api/demo-automation/clear-emergency-stop",
            "/api/okx-demo/reconcile",
        ):
            assert (await client.post(path)).status_code == 404
    recovery.assert_awaited_once()
    assert recovery.await_args.kwargs == {"operator_token": TOKEN}
    assert recovery.await_args.args[0].reservation_id == "a" * 64
    action.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("head", ["0062", "0063"])
async def test_manual_http_only_allows_stopped_observation(monkeypatch, head):
    instance = app(monkeypatch, head=head)
    stopped_status = AsyncMock(
        return_value={
            "capability_enabled": False,
            "trading_mode": "okx_demo",
            "demo_writes_enabled": False,
            "armed": False,
            "running": False,
            "emergency_stop": True,
            "locked": True,
            "recovered": True,
            "symbols": [],
            "scan_interval_seconds": 60,
            "max_trades_per_day": 1,
            "daily_loss_limit_pct": "0.01",
            "max_consecutive_losses": 1,
            "session_date": date(2026, 1, 1),
        }
    )
    history = AsyncMock(return_value=[])
    forbidden = AsyncMock()
    for name in (
        "stop",
        "disarm",
        "emergency_stop",
        "perform_native_action_v2",
        "reconcile_native_owned_v1",
        "native_journal_v1",
    ):
        monkeypatch.setattr(demo.safe_demo_automation, name, forbidden)
    monkeypatch.setattr(demo.safe_demo_automation, "status", stopped_status)
    monkeypatch.setattr(demo.safe_demo_automation, "history", history)
    auth = {"X-CTCC-Token": TOKEN}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        instance.state.native_manual_demo_recovery_confirmed = False
        assert (await client.get("/readiness")).status_code == 503
        instance.state.native_manual_demo_recovery_confirmed = True
        readiness = await client.get("/readiness")
        assert readiness.status_code == 200
        assert readiness.json() == {
            "status": "NATIVE_MANUAL_DEMO_POST_RECOVERY_STOPPED_V1",
            "database_head": head,
            "startup_recovery_confirmed": True,
            "execution_authority": False,
            "observation_only": True,
        }
        assert (await client.get("/liveness")).status_code == 200
        for path in ("/", "/dashboard"):
            response = await client.get(path)
            assert response.status_code == 200
            assert "<h1>Demo 停止狀態</h1>" in response.text
            assert response.headers["cache-control"] == "no-store"
        for endpoint in ("status", "history"):
            assert (
                await client.get(f"/api/demo-automation/{endpoint}")
            ).status_code == 401
        status = await client.get("/api/demo-automation/status", headers=auth)
        assert status.status_code == 200
        assert status.json()["emergency_stop"] is True
        assert status.json()["armed"] is False
        assert (
            await client.get("/api/demo-automation/history?limit=2", headers=auth)
        ).json() == []
        for path, method in manual._ROUTES.items():
            if method == "POST" or path.endswith("/native/journal"):
                denied = await client.request(method, path, headers=auth)
                assert denied.status_code == 409, path
                assert denied.json() == {
                    "detail": "native_manual_demo_observation_only"
                }
    stopped_status.assert_awaited_once_with()
    history.assert_awaited_once_with(2)
    forbidden.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("head", ["0062", "0063"])
async def test_current_reconciliation_requires_token_and_refuses_partial_reads(
    monkeypatch,
    head,
):
    from app.core import native_stopped_demo_reconciliation_0062_v1 as reconciliation

    instance = app(monkeypatch, head=head)
    report = {
        "database_head": head,
        "status": "CURRENT_INVENTORY_EMPTY",
        "account_complete": False,
        "execution_authority": False,
    }
    observe = AsyncMock(
        side_effect=[
            report,
            reconciliation.StoppedDemoReconciliation0062Error(
                reconciliation.ReconciliationRefusalReason.LOCAL_STATE_CHANGED
            ),
        ]
    )
    monkeypatch.setattr(
        reconciliation, "observe_stopped_demo_current_reconciliation_0062_v1", observe
    )
    path = "/api/demo-automation/native/current-reconciliation"
    auth = {"X-CTCC-Token": TOKEN}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        assert (await client.get(path)).status_code == 401
        assert (await client.get(f"{path}?limit=1", headers=auth)).status_code == 400
        observe.assert_not_awaited()
        complete = await client.get(path, headers=auth)
        assert complete.status_code == 200
        assert complete.headers["cache-control"] == "no-store"
        assert complete.json() == report
        rejected = await client.get(path, headers=auth)
        assert rejected.status_code == 409
        assert rejected.headers["cache-control"] == "no-store"
        assert rejected.headers["x-ctcc-reconciliation-reason"] == "local_state_changed"
        assert rejected.json() == {
            "detail": "stopped_demo_current_reconciliation_refused"
        }
        assert observe.await_count == 2
        assert all(
            call.kwargs == {"database_head": head} for call in observe.await_args_list
        )
        instance.state.native_manual_demo_database_head = "0058"
        wrong_profile = await client.get(path, headers=auth)
        assert wrong_profile.status_code == 409
        assert wrong_profile.json() == {
            "detail": "stopped_demo_current_reconciliation_profile_required"
        }
        assert "x-ctcc-reconciliation-reason" not in wrong_profile.headers
        assert observe.await_count == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure,reason",
    [
        ("settings", "settings_unconfirmed"),
        ("selection", "identity_unconfirmed"),
        ("local", "local_state_unconfirmed"),
        ("inventory", "exchange_inventory_unconfirmed"),
        ("unknown", "unavailable"),
    ],
)
async def test_current_reconciliation_sanitizes_failure_reasons(
    monkeypatch, failure, reason
):
    from app.core import native_stopped_demo_reconciliation_0062_v1 as reconciliation

    errors = {
        "settings": reconciliation.NativeManualDemoStartup0056Error,
        "selection": reconciliation.selectors.NativeDemoCallerReadinessErrorV2,
        "local": reconciliation.local.StoppedDemoLocalObservation0062Refused,
        "inventory": reconciliation.exchange_inventory.NativeDemoInventoryObservation0062Error,
        "unknown": ValueError,
    }
    private_detail = "private-diagnostic-sentinel"
    monkeypatch.setattr(
        reconciliation,
        "_observe",
        AsyncMock(side_effect=errors[failure](private_detail)),
    )
    instance = app(monkeypatch, head="0063")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        response = await client.get(
            "/api/demo-automation/native/current-reconciliation",
            headers={"X-CTCC-Token": TOKEN},
        )
    assert response.status_code == 409
    assert response.headers["x-ctcc-reconciliation-reason"] == reason
    assert response.headers["cache-control"] == "no-store"
    assert response.json() == {"detail": "stopped_demo_current_reconciliation_refused"}
    assert private_detail not in response.text
    assert all(private_detail not in value for value in response.headers.values())
