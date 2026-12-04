"""Synthetic current preflight orchestration. No exchange or PostgreSQL connections."""

from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.domain.source_primitives import ClockStamp, sha
from app.okx_live import pre_arm_readback_v1 as module


def _stamp(offset=0):
    return ClockStamp(
        utc_ns=1_790_000_000_000_000_000 + offset,
        monotonic_ns=40_000_000_000 + offset,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "current",
        "hold",
        "row_changed",
        "stale",
        "exposure",
        "no_control",
        "financial_valid",
        "financial_missing",
        "financial_invalid",
        "financial_stale",
    ],
)
async def test_current_readback_stays_advisory_and_checks_freshness_and_local_state(
    monkeypatch, case
):
    before = {
        "account_uid": "672001",
        "main_uid": "672002",
        "live_writer_oid": 31,
        "armed": False,
        "emergency_stop": True,
        "arm_id": None,
        "arm_expires_at": None,
        "revision": 12,
    } | {name: Decimal("0.1") for name in module._CAPS}
    account = SimpleNamespace(position_mode="net_mode")
    configured = SimpleNamespace(
        trading_mode="live",
        okx_live_read_max_retries=0,
        okx_live_expected_uid=SimpleNamespace(
            get_secret_value=lambda: before["account_uid"]
        ),
        okx_live_expected_main_uid=SimpleNamespace(
            get_secret_value=lambda: before["main_uid"]
        ),
    )
    cfg = {
        "region": "global",
        "operator_factory": None,
        "operator_pins": None,
        "writer_factory": None,
        "writer_pins": SimpleNamespace(writer_oid=31),
        "collector_factory": None,
        "collector_pins": None,
        "source_root": None,
    }
    monkeypatch.setattr(module.qualification, "_NATIVE_GUARD", lambda: None)
    monkeypatch.setattr(module.qualification, "_settings_pin_v1", lambda *_: b"test")
    stale = case in ("stale", "financial_stale")
    end = _stamp(6_000_000_000 if stale else 3_000_000)
    stamps = iter((_stamp(), end))
    monkeypatch.setattr(module.qualification, "_stamp", lambda: next(stamps))
    monkeypatch.setattr(
        module.runtime, "_replay_live_runtime_v1", lambda *_a, **_k: cfg
    )
    monkeypatch.setattr(module, "get_settings", lambda: configured)
    off = SimpleNamespace(
        origin=module.source._ORIGINS["global"], instruments=("BTC-USDT-SWAP",)
    )
    monkeypatch.setattr(module, "_off_settings", lambda *_: off)
    post = before | {"revision": 13} if case == "row_changed" else before
    local = AsyncMock(
        side_effect=[
            (None if case == "no_control" else before, case != "hold"),
            (None if case == "no_control" else post, True),
        ]
    )
    monkeypatch.setattr(module, "_local_snapshot", local)
    monkeypatch.setattr(
        module.controls,
        "NativeLiveOperatorControlRepositoryV1",
        lambda *_: SimpleNamespace(
            read_control_data_v1=AsyncMock(
                return_value=None
                if case == "no_control"
                else SimpleNamespace(row_sha256=sha(module.controls._row_json(before)))
            )
        ),
    )
    monkeypatch.setattr(
        module.ledger,
        "NativeLiveLedgerDataRepositoryV1",
        lambda *_: SimpleNamespace(preflight_data_v1=AsyncMock()),
    )
    monkeypatch.setattr(
        module.financial, "preflight_live_financial_collector_v1", AsyncMock()
    )
    monkeypatch.setattr(
        module.lifecycle, "preflight_owned_live_lifecycle_runtime_v1", AsyncMock()
    )
    lease = SimpleNamespace(binding_id="synthetic", verify_current=lambda: None)
    monkeypatch.setattr(
        module,
        "OkxLivePinnedGetClientV1",
        lambda **_: SimpleNamespace(pinned_get_lease=lambda: nullcontext(lease)),
    )
    data = {
        "synthetic_mock": False,
        "capture_completed": _stamp(2_000_000).model_dump(),
        "custody_sha256": "a" * 64,
        "no_open_positions_or_pending_orders_observed": case != "exposure",
    }
    collect = AsyncMock(return_value=data)
    monkeypatch.setattr(module.current, "collect_live_current_account_v1", collect)
    monkeypatch.setattr(
        module.current,
        "read_live_current_account_with_balance_v1",
        lambda *_a, **_k: SimpleNamespace(receipt=data),
    )
    monkeypatch.setattr(
        module, "_both_configs", lambda *_: (account, _stamp(1_000_000))
    )
    monkeypatch.setattr(module.source, "_read_original_page_bank", lambda *_: ())
    monkeypatch.setattr(
        module.risk_adapter, "live_instrument_data_v1", lambda *_a, **_k: None
    )
    monkeypatch.setattr(module.qualification, "_caps", lambda *_: (Decimal("0.1"),) * 4)
    include_financial = case.startswith("financial_")
    source_owner = object()
    completed = _stamp(2_000_000)

    @asynccontextmanager
    async def acquire(plan, *, private_root):
        assert include_financial
        assert plan.history_end - plan.history_start == timedelta(days=8)
        assert plan.region == "global" and plan.publication_barrier == _stamp()
        yield source_owner

    owned_view = {
        "uid": before["account_uid"],
        "main_uid": before["main_uid"],
        "current_completed": completed,
        "current_readback": SimpleNamespace(receipt=data),
        "account_config": account,
    }
    read_only = AsyncMock(
        return_value=None if case == "financial_missing" else True,
        side_effect=module.financial.LiveFinancialEpochError("private")
        if case == "financial_invalid"
        else None,
    )
    monkeypatch.setattr(module.source, "acquire_owned_live_source_v1", acquire)
    monkeypatch.setattr(
        module.source, "_replay_owned_live_source_v1", lambda *_a, **_k: owned_view
    )
    monkeypatch.setattr(
        module.financial, "inspect_owned_live_financial_window_v1", read_only
    )
    result = await module.observe_native_live_pre_arm_v1(
        object(),
        instrument_id="BTC-USDT-SWAP",
        direction="long",
        include_financial=include_financial,
    )
    assert result["status"] == (
        "OBSERVED_STOPPED" if case in ("current", "financial_valid") else "BLOCKED"
    )
    assert result["execution_authority"] is False
    assert result["order_writes"] == 0
    assert result["micro_live_ready_awaiting_operator_arm"] is False
    assert datetime.fromisoformat(result["observed_at"]).tzinfo is UTC
    assert result["checks"]["dedicated_credential"] is None
    assert result["checks"]["financial_epoch"] is {
        "financial_valid": True,
        "financial_invalid": False,
    }.get(case)
    if include_financial:
        read_only.assert_awaited_once_with(source_owner, factory=None, role_pins=None)
    else:
        read_only.assert_not_awaited()
    assert before["account_uid"] not in str(result)
    if case == "hold":
        assert local.await_count == 1
        assert collect.await_count == 0
        assert result["checks"]["no_local_holds"] is False
    else:
        assert local.await_count == 2
        assert collect.await_count == (0 if include_financial else 1)
        assert result["checks"]["fresh_account_source"] is (
            case in ("current", "exposure", "no_control")
            or (include_financial and not stale)
        )
    if case == "row_changed":
        assert result["checks"]["stopped_control"] is False
    if case == "row_changed" or stale:
        for key in ("account_identity", "key_permissions", "exchange_flat"):
            assert result["checks"][key] is None
        assert result["checks"]["risk_caps"] is None
    if case == "exposure":
        assert result["checks"]["exchange_flat"] is False
        assert result["checks"]["risk_caps"] is None
    if case == "no_control":
        assert result["checks"]["account_identity"] is True
        assert result["checks"]["stopped_control"] is False
        assert result["checks"]["risk_caps"] is None


@pytest.mark.asyncio
async def test_initial_private_runtime_error_leaves_unmeasured_checks_unknown(
    monkeypatch,
):
    def bad_config(*_args, **_kwargs):
        raise ValueError("secret diagnostic")

    monkeypatch.setattr(module.qualification, "_NATIVE_GUARD", lambda: None)
    monkeypatch.setattr(module.runtime, "_replay_live_runtime_v1", bad_config)
    result = await module.observe_native_live_pre_arm_v1(
        object(), instrument_id="BTC-USDT-SWAP", direction="long"
    )
    assert result["status"] == "BLOCKED"
    assert all(value is None for value in result["checks"].values())
    assert "secret diagnostic" not in str(result)
