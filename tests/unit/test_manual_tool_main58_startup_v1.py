"""Actual ASGI lifespan/router composition with synthetic lower source seams."""

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from app import main
from app.api.routers import demo_automation as routes
from app.core import native_manual_demo_lifespan_0056_v1 as startup
from scripts.verify_migration_identity import database_head
from tests.unit.test_native_journal_api_v1 import response
from tests.unit.test_native_manual_demo_http_0056_v1 import TOKEN, app
from tests.unit.test_native_manual_demo_lifespan_0056_v1 import (
    settings as manual_settings,
)


@pytest.mark.asyncio
@pytest.mark.parametrize("head", ("0056", "0057", "0058"))
async def test_verified_manual_startup_reaches_same_authenticated_journal_and_retires(
    monkeypatch, head
):
    instance = app(monkeypatch, ready=False)
    lower = AsyncMock(return_value=head)
    stop, dispose = AsyncMock(), AsyncMock()
    journal = AsyncMock(return_value=response())
    monkeypatch.setattr(startup, "start_manual_demo_0056_v1", lower)
    monkeypatch.setattr(main.safe_demo_automation, "stop", stop)
    monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=dispose))
    monkeypatch.setattr(routes.safe_demo_automation, "native_journal_v1", journal)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://local"
    ) as client:
        assert (await client.get("/readiness")).status_code == 503
        async with main.lifespan(instance):
            lower.assert_awaited_once_with(
                main.settings, main.AsyncSessionFactory, main.safe_demo_automation
            )
            ready = await client.get("/readiness")
            assert ready.status_code == 200 and ready.json()["database_head"] == head
            denied = await client.get("/api/demo-automation/native/journal")
            assert denied.status_code == 401
            journal.assert_not_awaited()
            result = await client.get(
                "/api/demo-automation/native/journal?limit=20",
                headers={"X-CTCC-Token": TOKEN},
            )
            assert result.status_code == 200
            assert result.json()["execution_authority"] is False
            journal.assert_awaited_once_with(limit=20, operator_token=TOKEN)
            assert (
                await client.post("/api/demo-automation/native/journal")
            ).status_code == 405
            assert (await client.post("/api/okx-live/order")).status_code == 404
        assert instance.state.native_manual_demo_recovery_confirmed is False
        assert instance.state.native_manual_demo_database_head is None
        assert (
            await client.get(
                "/api/demo-automation/native/journal", headers={"X-CTCC-Token": TOKEN}
            )
        ).status_code == 503
    stop.assert_awaited_once()
    dispose.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("head", (None, True, "0060", "0058 "))
async def test_unknown_head_never_exposes_manual_journal_or_ready(monkeypatch, head):
    instance = app(monkeypatch, ready=False)
    stop, dispose = AsyncMock(), AsyncMock()
    monkeypatch.setattr(
        startup, "start_manual_demo_0056_v1", AsyncMock(return_value=head)
    )
    monkeypatch.setattr(main.safe_demo_automation, "stop", stop)
    monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=dispose))
    with pytest.raises(
        RuntimeError, match="^native_manual_demo_database_head_unconfirmed$"
    ):
        async with main.lifespan(instance):
            raise AssertionError("unverified source cannot enter the HTTP lifespan")
    assert instance.state.native_manual_demo_recovery_confirmed is False
    assert instance.state.native_manual_demo_database_head is None
    stop.assert_not_awaited()
    dispose.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("worker_enabled", [False, True])
@pytest.mark.parametrize("head", ["0062", "0063"])
async def test_manual_lifespan_serves_only_the_stopped_profile(
    monkeypatch, worker_enabled, head
):
    instance = app(monkeypatch, ready=False)
    vars(main.settings).update(
        vars(manual_settings(submission_outbox_enabled=worker_enabled))
    )
    monkeypatch.setattr(
        startup, "start_manual_demo_0056_v1", AsyncMock(return_value=head)
    )
    stop, dispose, start_worker = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(main.safe_demo_automation, "stop", stop)
    monkeypatch.setattr(main, "engine", SimpleNamespace(dispose=dispose))
    monkeypatch.setattr(main.submission_outbox_runtime, "start", start_worker)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://local"
    ) as client:
        assert (await client.get("/readiness")).status_code == 503
        if worker_enabled:
            with pytest.raises(startup.NativeManualDemoStartup0056Error):
                async with main.lifespan(instance):
                    pytest.fail(f"DB{head} admitted an outbox worker")
            stop.assert_not_awaited()
        else:
            async with main.lifespan(instance):
                ready = await client.get("/readiness")
                assert ready.status_code == 200
                body = ready.json()
                assert body["status"] == "NATIVE_MANUAL_DEMO_POST_RECOVERY_STOPPED_V1"
                assert body["database_head"] == head
                assert body["observation_only"] is True
                assert body["execution_authority"] is False
            stop.assert_awaited_once()
        assert (await client.get("/readiness")).status_code == 503
    start_worker.assert_not_awaited()
    dispose.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("head", "code"),
    (
        ("0059", "ctcc_db0059_requires_recovery_only_profile"),
        ("0060", "ctcc_db0060_requires_report_only_profile"),
        ("0061", "ctcc_db0061_requires_configuration_recovery_profile"),
        ("0062", "ctcc_venue_database_profile_unsupported"),
        ("0063", "ctcc_venue_database_profile_unsupported"),
        ("0057", "ctcc_venue_database_profile_unsupported"),
        ("0017", "ctcc_venue_database_profile_unsupported"),
    ),
)
async def test_general_venue_lifespan_cannot_open_non_trading_head(
    monkeypatch, head, code
):
    instance = app(monkeypatch, ready=False)
    main.settings.ctcc_native_demo_manual_lifespan_0056_v1 = False
    connect = AsyncMock(return_value=head)
    dispose = AsyncMock()

    @asynccontextmanager
    async def open_database():
        yield SimpleNamespace(run_sync=connect)

    venue_startup = AsyncMock()
    monkeypatch.setattr(
        main, "engine", SimpleNamespace(connect=open_database, dispose=dispose)
    )
    monkeypatch.setattr(main.okx_demo_service, "startup", venue_startup)
    with pytest.raises(RuntimeError, match=f"^{code}$"):
        async with main.lifespan(instance):
            pytest.fail("general venue lifecycle entered a non-trading profile")
    connect.assert_awaited_once()
    dispose.assert_awaited_once()
    venue_startup.assert_not_awaited()


@pytest.mark.asyncio
async def test_general_venue_schema_accepts_the_current_database(monkeypatch):
    read = AsyncMock(return_value="0058")

    @asynccontextmanager
    async def open_database():
        yield SimpleNamespace(run_sync=read)

    monkeypatch.setattr(main, "engine", SimpleNamespace(connect=open_database))
    await main._require_general_venue_schema()
    read.assert_awaited_once_with(database_head)
