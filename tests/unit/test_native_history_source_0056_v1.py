"""Configured history observation boundaries without external exchange requests."""

from contextlib import nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.demo_automation import native_history_source_0056_v1 as source
from app.domain.source_primitives import decode
from app.trade_qualification import account_history_source_v1 as history
from app.trade_qualification import account_original_balance_measurement_v1 as measured
from app.trade_qualification import native_demo_control_owner_v2 as control_owner


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("bootstrap_only", "stopped", "control_changed", "physical_0058"),
    [
        (False, False, False, False),
        (False, False, True, False),
        (True, True, False, False),
        (True, True, True, False),
        (True, False, False, False),
        (True, True, False, True),
        (True, True, True, True),
        (True, False, False, True),
    ],
)
async def test_history_uses_one_pinned_selection_and_withholds_changed_endpoint(
    monkeypatch, tmp_path, bootstrap_only, stopped, control_changed, physical_0058
):
    factories = SimpleNamespace(writer_factory=object())
    role_evidence = object()
    lease = SimpleNamespace(verify_current=Mock())
    client = SimpleNamespace(pinned_read_session=Mock(return_value=nullcontext(lease)))
    scope = history.NativeHistoryScopeV1("123", "321", "a" * 64, ("BTC-USDT-SWAP",))
    selection = SimpleNamespace(
        factories=factories, source_roles_0056=role_evidence, scope_config=scope
    )
    before = SimpleNamespace(
        control=SimpleNamespace(state=SimpleNamespace(emergency_stop=stopped))
    )
    after = SimpleNamespace(
        control=SimpleNamespace(
            state=SimpleNamespace(revision=7), event_sha256="b" * 64
        ),
        server_incarnation_sha256="c" * 64,
        role_route_sha256="d" * 64,
        writer_catalog=SimpleNamespace(native_definitions_sha256="e" * 64),
    )
    selector = AsyncMock(return_value=selection)
    observe = AsyncMock(side_effect=(before, after, after))
    genesis = AsyncMock(return_value=SimpleNamespace(source_sha256="a" * 64))
    monkeypatch.setattr(control_owner, "_read_genesis", genesis)
    collect = AsyncMock(return_value="f" * 64)
    compare = Mock(side_effect=ValueError if control_changed else None)
    reopen = Mock(return_value="f" * 64)
    dispose = AsyncMock()
    monkeypatch.setattr(source, "OkxDemoPrivateRestClient", Mock(return_value=client))
    if physical_0058:
        monkeypatch.setattr(
            source.selectors,
            "select_configured_demo_history_identity_0058_v1",
            selector,
        )
        monkeypatch.setattr(source.selectors, "_record", Mock(return_value=object()))
        monkeypatch.setattr(
            source.selectors,
            "_history_bootstrap_roles_0058",
            Mock(return_value=role_evidence),
        )
    else:
        monkeypatch.setattr(
            source.selectors, "select_configured_demo_source_identity_0056_v1", selector
        )
    monkeypatch.setattr(source, "_observe_control", observe)
    monkeypatch.setattr(source, "_readback_control", compare)
    monkeypatch.setattr(
        history, "acquire_configured_history_current_source_0056_v1", collect
    )
    monkeypatch.setattr(source, "_history_bundle_hash", reopen)
    monkeypatch.setattr(source, "_dispose", dispose)

    if control_changed or (bootstrap_only and not stopped):
        with pytest.raises(ValueError):
            await source._capture(
                object(),
                "BTC-USDT-SWAP",
                tmp_path,
                bootstrap_only=bootstrap_only,
                physical_0058=physical_0058,
            )
        reopen.assert_not_called()
    else:
        receipt = decode(
            await source._capture(
                object(),
                "BTC-USDT-SWAP",
                tmp_path,
                bootstrap_only=bootstrap_only,
                physical_0058=physical_0058,
            )
        )
        assert receipt["history_bundle_sha256"] == "f" * 64
        assert receipt["database_head"] == ("0058" if physical_0058 else "0056")
        assert receipt.get("measured_genesis_sha256") == (
            "a" * 64 if bootstrap_only else None
        )
        assert receipt["capture_contract"] == "ctcc.demo_account_plan.v5"
        assert receipt["current_v7_page_chains_verified"] is False
        assert receipt["admission"] == "DENY"
        assert receipt["history_tail_closed"] is receipt["account_complete"] is False
        assert receipt["post_g12_eligible"] is receipt["execution_authority"] is False
        assert receipt["order_writes"] == 0
        assert "uid" not in receipt and "mainUid" not in receipt
        reopen.assert_called_once_with(tmp_path / "history-raw")
        lease.verify_current.assert_called_once()
    selector.assert_awaited_once_with(
        private_client=client, read_session=lease, instrument_ids=("BTC-USDT-SWAP",)
    )
    dispose.assert_awaited_once_with(selection, factories)
    if bootstrap_only and not stopped:
        assert observe.await_count == 1
        collect.assert_not_awaited()
        genesis.assert_not_awaited()
        return
    collect.assert_awaited_once_with(
        selection=selection,
        read_session=lease,
        private_client=client,
        raw_root=tmp_path / "history-raw",
        companion_root=tmp_path / "history-companion",
        bootstrap_only=bootstrap_only,
    )
    assert compare.call_args_list[0].args == (before, after)
    if bootstrap_only and not control_changed:
        assert observe.await_count == compare.call_count + 1 == 3
        assert all(
            call.kwargs
            == ({"profile": source.profiles.DB0058} if physical_0058 else {})
            for call in observe.await_args_list
        )
        assert compare.call_args_list[1].args == (after, after)
        genesis.assert_awaited_once_with(
            factories.writer_factory,
            control_owner.LedgerScope(account_id="123", settlement_currency="USDT"),
        )
    else:
        assert observe.await_count == compare.call_count + 1 == 2
        genesis.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", [False, True])
@pytest.mark.parametrize("bootstrap", [False, True])
async def test_installed_history_publishes_only_after_unchanged_profile(
    monkeypatch, tmp_path, changed, bootstrap
):
    profile = tmp_path / "tool-profile.json"
    settings = object()
    require = Mock(side_effect=[settings, object() if changed else settings])
    capture = AsyncMock(return_value=b"synthetic receipt")
    publish = Mock(return_value="d" * 64)
    retain = Mock()
    monkeypatch.setattr(source, "_installed_source_settings_0058", require)
    monkeypatch.setattr(source, "_attempt", Mock(return_value=tmp_path))
    if bootstrap:
        monkeypatch.setattr(source, "_capture", capture)
        observe = source.bootstrap_installed_demo_history_0058_v1
        name = "db0058-measured-history-genesis.json"
    else:
        monkeypatch.setattr(source, "_read_committed_genesis_0058", capture)
        observe = source.verify_installed_demo_history_genesis_0058_v1
        name = "db0058-history-genesis-readback.json"
    monkeypatch.setattr(source, "_publish_history_receipt", publish)
    monkeypatch.setattr(source, "_retain_incomplete", retain)
    if changed:
        with pytest.raises(source.NativeHistorySource0056Error, match="_refused"):
            await observe("BTC-USDT-SWAP", profile=profile, profile_sha256="a" * 64)
        publish.assert_not_called()
        if bootstrap:
            retain.assert_called_once_with(tmp_path)
        else:
            retain.assert_not_called()
    else:
        result = await observe(
            "BTC-USDT-SWAP", profile=profile, profile_sha256="a" * 64
        )
        assert result.database_head == "0058" and result.admission == "DENY"
        assert result.account_complete is result.execution_authority is False
        publish.assert_called_once_with(tmp_path, capture.return_value, name)
        retain.assert_not_called()
    if bootstrap:
        capture.assert_awaited_once_with(
            settings, "BTC-USDT-SWAP", tmp_path, bootstrap_only=True, physical_0058=True
        )
    else:
        capture.assert_awaited_once_with(settings, "BTC-USDT-SWAP")
    assert require.call_count == 2


@pytest.mark.parametrize("revision", [31, 63, 95])
def test_diagnostic_stops_before_append_requiring_original_checkpoint(revision):
    with pytest.raises(history.NativeHistorySourceError, match="checkpoint_requires"):
        history._require_source_history_revision_0056(revision)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", [None, "main_uid", "stop_event", "absent_genesis"])
async def test_history_readback_pins_committed_genesis_to_stopped_account(
    monkeypatch, fault
):
    settings = object()
    roles = object()
    lease = Mock()
    client = SimpleNamespace(pinned_read_session=Mock(return_value=nullcontext(lease)))
    factories = SimpleNamespace(writer_factory=object())
    origin = "https://openapi.okx.com"
    selection = SimpleNamespace(
        factories=factories,
        source_roles_0058=roles,
        current_plan=SimpleNamespace(
            environment="demo",
            expected_uid="123",
            expected_main_uid="321",
            settlement_currency="USDT",
            origin=origin,
        ),
    )
    scope = control_owner.LedgerScope(account_id="123", settlement_currency="USDT")
    genesis = SimpleNamespace(
        scope=scope,
        first_batch_sha256="a" * 64,
        source_sha256="b" * 64,
        original_measurement=b"private original measurement",
    )
    reader = AsyncMock(
        return_value=genesis,
        side_effect=ValueError("no committed sequence one")
        if fault == "absent_genesis"
        else None,
    )
    balance = Mock(
        return_value={
            "environment": "demo",
            "account_id": "123",
            "main_uid": "654" if fault == "main_uid" else "321",
            "settlement_currency": "USDT",
            "origin": origin,
        }
    )
    control = SimpleNamespace(
        control=SimpleNamespace(
            state=SimpleNamespace(revision=3),
            event_sha256="c" * 64,
            observed_at=datetime(2026, 12, 14, tzinfo=UTC),
        ),
        server_incarnation_sha256="d" * 64,
        role_route_sha256="e" * 64,
        writer_catalog=SimpleNamespace(native_definitions_sha256="f" * 64),
    )
    signed_selector = AsyncMock(return_value=selection)
    collect = AsyncMock(side_effect=AssertionError("history capture attempted"))
    dispose = AsyncMock()
    monkeypatch.setattr(source, "OkxDemoPrivateRestClient", Mock(return_value=client))
    monkeypatch.setattr(
        source.selectors,
        "_record",
        Mock(return_value={"evidence": SimpleNamespace(binding_sha256="0" * 64)}),
    )
    monkeypatch.setattr(
        source.selectors,
        "select_configured_demo_source_identity_0058_v1",
        signed_selector,
    )
    monkeypatch.setattr(control_owner, "_read_genesis", reader)
    monkeypatch.setattr(measured, "_read", balance)
    monkeypatch.setattr(source, "_observe_control", AsyncMock(return_value=control))
    monkeypatch.setattr(
        source,
        "_readback_control",
        Mock(side_effect=ValueError if fault == "stop_event" else None),
    )
    monkeypatch.setattr(source, "_dispose", dispose)
    monkeypatch.setattr(
        history, "acquire_configured_history_current_source_0056_v1", collect
    )

    if fault:
        with pytest.raises(ValueError):
            await source._read_committed_genesis_0058(settings, "BTC-USDT-SWAP")
        lease.verify_current.assert_not_called()
    else:
        document = decode(
            await source._read_committed_genesis_0058(settings, "BTC-USDT-SWAP")
        )
        assert document["measured_genesis_sha256"] == "b" * 64
        assert document["first_batch_sha256"] == "a" * 64
        assert document["selector_binding_sha256"] == "0" * 64
        assert document["history_writes"] == document["order_writes"] == 0
        assert document["admission"] == "DENY"
        assert document["history_tail_closed"] is document["account_complete"] is False
        assert "main_uid" not in document and "account_id" not in document
        lease.verify_current.assert_called_once_with()
    reader.assert_awaited_once_with(factories.writer_factory, scope)
    signed_selector.assert_awaited_once_with(
        private_client=client, read_session=lease, instrument_ids=("BTC-USDT-SWAP",)
    )
    collect.assert_not_called()
    dispose.assert_awaited_once_with(selection, factories)


def test_distinct_history_owner_is_refused_by_legacy_financial_consumer(monkeypatch):
    monkeypatch.setattr(history, "_financial_key_v1", lambda key: None)
    owner = object.__new__(history._OwnedNativeHistoryCurrentSource0056V1)
    with pytest.raises(history.NativeHistorySourceError, match="owner_unavailable"):
        history._take_financial_assembly_v2(owner, key=None)
    with pytest.raises(history.NativeHistorySourceError, match="owner_unavailable"):
        history.consume_owned_native_history_current_source_only_v1(owner)
