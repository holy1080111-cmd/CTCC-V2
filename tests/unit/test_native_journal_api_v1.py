"""Authenticated HTTP wiring with declared DATA responses; no provider or DB."""

from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest
from fastapi import FastAPI

from app.api import security
from app.api.routers import demo_automation as routes
from app.demo_automation.native_journal_models_v1 import (
    NativeJournalReadoutV1,
    NativeJournalReadoutV2,
)

TOKEN = "declared-synthetic-local-journal-token-000000000000"


def response():
    return NativeJournalReadoutV1(
        account_binding_sha256="b" * 64,
        database_head="0058",
        observed_at=datetime(2026, 11, 20, tzinfo=UTC),
        limit=20,
        total_native=0,
        unresolved_native=0,
        unresolved_other=0,
        truncated=False,
        entries=(),
    )


@pytest.fixture
def app(monkeypatch):
    monkeypatch.setattr(
        security,
        "get_settings",
        lambda: SimpleNamespace(api_token_is_safe=True, api_token_value=TOKEN),
    )
    application = FastAPI()
    application.include_router(routes.router)
    return application


@pytest.mark.asyncio
async def test_unauthenticated_journal_never_reaches_native_source(app, monkeypatch):
    calls = []

    async def unavailable(**kwargs):
        calls.append(kwargs)
        raise AssertionError("must not reach native source")

    monkeypatch.setattr(routes.safe_demo_automation, "native_journal_v1", unavailable)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        for headers in ({}, {"X-CTCC-Token": "wrong"}):
            result = await client.get(
                "/api/demo-automation/native/journal", headers=headers
            )
            assert result.status_code == 401
    assert calls == []


@pytest.mark.asyncio
async def test_authenticated_get_passes_exact_header_and_bounded_limit_only(
    app, monkeypatch
):
    calls = []

    async def data_only(**kwargs):
        calls.append(kwargs)
        return response()

    monkeypatch.setattr(routes.safe_demo_automation, "native_journal_v1", data_only)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.get(
            "/api/demo-automation/native/journal?limit=20",
            headers={"X-CTCC-Token": TOKEN},
        )
        assert result.status_code == 200
        value = result.json()
        assert value["entries"] == [] and value["account_complete"] is False
        assert value["schema_version"] == "ctcc.native_journal_readout.v1"
        assert "pending_leverage_configurations" not in value
        assert value["execution_authority"] is value["order_retry_authority"] is False
        assert TOKEN not in result.text
    assert calls == [{"limit": 20, "operator_token": TOKEN}]


@pytest.mark.asyncio
@pytest.mark.parametrize("limit", ("0", "101", "true"))
async def test_unbounded_or_noninteger_page_is_rejected_before_source(
    app, monkeypatch, limit
):
    calls = []

    async def data_only(**kwargs):
        calls.append(kwargs)
        return response()

    monkeypatch.setattr(routes.safe_demo_automation, "native_journal_v1", data_only)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.get(
            "/api/demo-automation/native/journal?limit=" + limit,
            headers={"X-CTCC-Token": TOKEN},
        )
        assert result.status_code == 422
    assert calls == []


@pytest.mark.asyncio
async def test_source_failure_is_unknown_and_private_details_never_reach_ui(
    app, monkeypatch
):
    async def refused(**kwargs):
        raise RuntimeError("private source credential account uid must stay hidden")

    monkeypatch.setattr(routes.safe_demo_automation, "native_journal_v1", refused)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        result = await client.get(
            "/api/demo-automation/native/journal", headers={"X-CTCC-Token": TOKEN}
        )
        assert result.status_code == 409
        assert result.json() == {"detail": "native_demo_journal_unavailable"}


@pytest.mark.asyncio
async def test_version_two_journal_is_explicit_and_authenticated(app, monkeypatch):
    calls = []

    async def data_only(**kwargs):
        calls.append(kwargs)
        row = response().model_dump(exclude={"schema_version"})
        return NativeJournalReadoutV2(**row, pending_leverage_configurations=())

    monkeypatch.setattr(routes.safe_demo_automation, "native_journal_v1", data_only)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        path = "/api/demo-automation/native/journal?limit=20&version="
        assert (await client.get(path + "2")).status_code == 401
        headers = {"X-CTCC-Token": TOKEN}
        assert (await client.get(path + "3", headers=headers)).status_code == 422
        response_v2 = await client.get(path + "2", headers=headers)
        assert response_v2.status_code == 200
        assert response_v2.json()["schema_version"] == "ctcc.native_journal_readout.v2"
        assert response_v2.json()["pending_leverage_configurations"] == []
        assert TOKEN not in response_v2.text
    assert calls == [{"limit": 20, "operator_token": TOKEN, "version": "2"}]


@pytest.mark.asyncio
async def test_g12_readout_get_is_authenticated_and_rejects_ambiguous_queries(
    app, monkeypatch
):
    calls = []

    async def readout(**kwargs):
        calls.append(kwargs)
        return routes.NativeG12EvidenceReadoutV1(
            database_head="0058",
            observed_at=datetime(2026, 11, 20, tzinfo=UTC),
            entries=(),
            truncated=False,
        )

    monkeypatch.setattr(
        routes.safe_demo_automation, "native_g12_evidence_readout_v1", readout
    )
    path = "/api/demo-automation/native/g12-evidence"
    invocation = "a" * 32
    attempt = "b" * 32
    headers = {"X-CTCC-Token": TOKEN}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://local"
    ) as client:
        assert (await client.get(path)).status_code == 401
        for query in (
            "?limit=0",
            "?limit=21",
            "?invocation_id=../foreign",
            f"?attempt_id={attempt}",
            f"?invocation_id={invocation}&invocation_id={attempt}",
            f"?uid=private&invocation_id={invocation}",
        ):
            assert (await client.get(path + query, headers=headers)).status_code == 422
        assert not calls
        result = await client.get(path + "?limit=2", headers=headers)
        assert result.status_code == 200
        assert result.headers["Cache-Control"] == "no-store"
        assert result.json()["schema_version"] == "ctcc.native_g12_evidence_readout.v1"
        assert result.json()["entries"] == []
        assert result.json()["execution_authority"] is False
        assert result.json()["order_retry_authority"] is False
        assert result.json()["source_authenticity_verified"] is False
        absent = await client.get(
            path + f"?invocation_id={invocation}&attempt_id={attempt}", headers=headers
        )
        assert absent.status_code == 404
        assert absent.json() == {"detail": "native_demo_g12_evidence_missing"}
        assert TOKEN not in result.text + absent.text
    assert calls == [
        {
            "limit": 2,
            "invocation_id": None,
            "attempt_id": None,
            "operator_token": TOKEN,
        },
        {
            "limit": 20,
            "invocation_id": invocation,
            "attempt_id": attempt,
            "operator_token": TOKEN,
        },
    ]
