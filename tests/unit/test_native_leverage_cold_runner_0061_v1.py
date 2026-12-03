"""Offline checks for exact account binding and the cold recovery CLI."""

import json
from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from scripts import recover_native_demo_leverage_0061_v1 as runner


def test_default_cli_observes_then_serializes_redacted_proof(monkeypatch, capsys):
    now = datetime(2026, 11, 20, tzinfo=UTC)
    proof = runner.cold.NativeLeverageColdConfigurationReadbackV1(
        "a" * 64, "b" * 64, 2, "c" * 64, now, now
    )
    operation = AsyncMock(return_value=proof)
    monkeypatch.setattr(runner, "recover_configured_demo_leverage_0061_v1", operation)
    assert runner.main(["--intent-id", "a" * 64]) == 0
    operation.assert_awaited_once_with("a" * 64, resolve=False)
    output = json.loads(capsys.readouterr().out)
    assert output["intent_id"] == "a" * 64
    assert output["classification"] == "not_sent"
    assert output["observed_at"] == now.isoformat()
    assert output["execution_authority"] is output["order_retry_authority"] is False


def test_cli_uncertain_resolution_is_reported_once_without_retry(monkeypatch, capsys):
    operation = AsyncMock(
        side_effect=runner.cold.NativeLeverageColdConfigurationUncertain
    )
    monkeypatch.setattr(runner, "recover_configured_demo_leverage_0061_v1", operation)
    assert runner.main(["--intent-id", "a" * 64, "--resolve"]) == 3
    operation.assert_awaited_once_with("a" * 64, resolve=True)
    assert json.loads(capsys.readouterr().out) == {
        "status": "INCOMPLETE",
        "code": "cold_configuration_readback_required",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("wrong_purpose", (False, True))
async def test_recovery_may_only_use_restricted_writer_for_the_original_signed_uid(
    monkeypatch, wrong_purpose
):
    settings = SimpleNamespace(okx_demo_allowed_symbol_list=("BTC-USDT-SWAP",))
    monkeypatch.setattr(runner, "get_settings", lambda: settings)
    policy = Mock()
    monkeypatch.setattr(runner.selectors, "_require_recovery_only_policy_0059", policy)
    client = SimpleNamespace(pinned_read_session=lambda: nullcontext("synthetic-lease"))
    monkeypatch.setattr(runner, "OkxDemoPrivateRestClient", lambda **_: client)
    factories, roles = object(), object()
    selection = SimpleNamespace(
        factories=factories, scope_config=SimpleNamespace(expected_uid="610061")
    )
    select = AsyncMock(return_value=selection)
    monkeypatch.setattr(
        runner.selectors, "select_demo_configuration_recovery_0061_v1", select
    )
    purpose = (
        object() if wrong_purpose else runner.selectors._CONFIGURATION_RECOVERY_0061
    )
    monkeypatch.setattr(
        runner.selectors,
        "_record",
        lambda value: {"purpose_0056": purpose, "source_roles_0056": roles},
    )
    monkeypatch.setattr(
        runner.selectors,
        "_selection_database_profile_0056",
        lambda value: runner.profiles.DB0061,
    )
    dispose = AsyncMock()
    monkeypatch.setattr(runner.caller, "_dispose_selection", dispose)
    writer = AsyncMock()
    monkeypatch.setattr(
        runner.cold, "reconcile_expired_prepared_leverage_configuration_0061_v1", writer
    )
    if wrong_purpose:
        with pytest.raises(runner.cold.NativeLeverageColdConfigurationRefused):
            await runner.recover_configured_demo_leverage_0061_v1(
                "a" * 64, resolve=True
            )
        writer.assert_not_awaited()
    else:
        await runner.recover_configured_demo_leverage_0061_v1("a" * 64, resolve=True)
        writer.assert_awaited_once_with(
            factories,
            roles,
            runner.LedgerScope(
                environment="demo", account_id="610061", settlement_currency="USDT"
            ),
            "a" * 64,
        )
    select.assert_awaited_once_with(
        private_client=client,
        read_session="synthetic-lease",
        instrument_ids=("BTC-USDT-SWAP",),
    )
    policy.assert_called_once_with(settings)
    dispose.assert_awaited_once_with(selection, factories)
