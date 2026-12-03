"""Offline only: no Control owner, live database or OKX I/O."""

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from threading import RLock
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import AsyncSession

from app.demo_automation import DemoAutomationSafetyError
from app.demo_automation import native_caller_v2 as caller
from app.demo_automation.native_requests_v2 import (
    CONFIGURE_LEVERAGE_CONFIRMATION_V1,
    NativeDemoConfigureLeverageRequestV1,
    NativeDemoConfigureLeverageResultV1,
)
from app.domain.source_primitives import PublicReceiptError, canonical, decode, sha
from tests.unit.native_function_primitive_fixture_v1 import foreign_primitive_v1


def request_fields():
    return {
        "instrument_id": "BTC-USDT-SWAP",
        "strategy": "trend_pullback",
        "contracts": "1",
        "leverage_ceiling": 5,
        "confirmation": CONFIGURE_LEVERAGE_CONFIRMATION_V1,
    }


def test_real_configuration_source_bootstrap_root_identity_and_explicit_route():
    from app.api.routers import demo_automation
    from app.exchange.okx import native_demo_source_identity_v2 as identity
    from app.trade_qualification import native_controlled_account_source_v6 as source
    from app.trade_qualification import (
        native_leverage_configuration_v1 as configuration,
    )

    assert source._source_bootstrap_marker_v6() is None
    configuration._NATIVE_GUARD()
    assert len(identity.read_native_demo_source_contract_v2()) == 5
    matches = [
        route
        for route in demo_automation.router.routes
        if route.path == "/api/demo-automation/native/configure-leverage"
    ]
    assert len(matches) == 1 and matches[0].methods == {"POST"}
    assert matches[0].response_model is NativeDemoConfigureLeverageResultV1


def test_configuration_request_and_result_have_no_order_or_arm_fields():
    request = NativeDemoConfigureLeverageRequestV1(**request_fields())
    selected = caller._freeze_request_v2(request)
    assert selected.action == "configure_leverage" and selected.leverage == 5
    assert set(request.model_dump()) == set(request_fields())
    data = NativeDemoConfigureLeverageResultV1(
        invocation_id="synthetic",
        classification="no_change",
        configuration_outcome_id="1" * 64,
        receipt_sha256="2" * 64,
    )
    assert data.execution_authority is False and data.order_retry_authority is False


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("leverage_ceiling", True),
        ("leverage_ceiling", 4),
        ("contracts", "0"),
        ("confirmation", ""),
        ("arm_confirmation", "untrusted"),
        ("uid", "untrusted"),
    ],
)
def test_configuration_caller_rejects_constructed_or_injected_fields(field, value):
    request = NativeDemoConfigureLeverageRequestV1.model_construct(**request_fields())
    request.__dict__[field] = value
    with pytest.raises(DemoAutomationSafetyError):
        caller._freeze_request_v2(request)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("registered", "head", "control_mode", "permitted"),
    [
        (True, "0058", "disarmed", True),
        (True, "0058", "armed", False),
        (True, "0058", "stopped", False),
        (True, "0058", "expired", False),
        (True, "0057", "disarmed", False),
        (False, "0058", "disarmed", False),
        (False, "0058", "armed", True),
    ],
)
async def test_current_writer_admits_only_the_owned_disarmed_0058_configuration(
    monkeypatch, registered, head, control_mode, permitted
):
    from app.database.repositories.demo_control import ControlObservation
    from app.trade_qualification import native_controlled_account_source_v6 as source

    profile = source.database_profiles.from_head(head)
    report = source.control56.roles56.RestrictedNativeRoles0056ObservationV1(
        "1" * 64,
        "2" * 64,
        "3" * 64,
        "4" * 64,
        schema=source.database_profiles.schema(
            profile, "ctcc.native_only.restricted0056_role_observation.v1"
        ),
        database_head=head,
    )
    roles = source.witness56.RestrictedNativeRoles0056WitnessV1(
        report,
        "5" * 64,
        "6" * 64,
        schema=source.database_profiles.schema(
            profile, "ctcc.native_only.restricted0056_runtime_witness.v1"
        ),
    )
    at = datetime(2026, 11, 15, tzinfo=UTC)
    scope = source.control.ControlScope("demo", "085002")
    pins = source.control.ControlPins("7" * 64, "8" * 64, "9" * 64)
    control = source.control.acquire(
        None, scope=scope, owner_sha256="a" * 64, pins=pins, now=at
    )
    if control_mode == "armed":
        control = replace(
            control, arm_request_id="b" * 64, arm_expires_at=at + timedelta(seconds=5)
        )
    elif control_mode == "stopped":
        control = replace(control, emergency_stop=True)
    observed_at = (
        control.lease_until if control_mode == "expired" else at + timedelta(seconds=1)
    )
    expected = ControlObservation(control, "c" * 64, at)
    actual = replace(expected, observed_at=observed_at)
    factories = object()

    @asynccontextmanager
    async def begin():
        yield

    session = SimpleNamespace(begin=begin)

    @asynccontextmanager
    async def factory():
        yield session

    @asynccontextmanager
    async def held(selected, writer, control_scope, **arguments):
        assert (selected, writer, control_scope) == (factories, session, scope)
        assert arguments == {
            "roles": roles,
            "purpose": source.control56.NativeWriterControlPurpose0056.PREPARE_OBSERVATION,
            **source.database_profiles.arguments(profile),
        }
        yield SimpleNamespace(
            observation=SimpleNamespace(control=actual), check_held=Mock()
        )

    binding = object()
    attempt = {
        "configuration_binding": binding,
        "control": {
            "factory": factory,
            "scope": scope,
            "observation": expected,
            "owner_sha256": control.owner_sha256,
            "pins": pins,
        },
        "expires_at": control.lease_until + timedelta(seconds=1),
    }
    flat = source._FLAT_CONFIGURATION_SOURCE_V1
    stamp = Mock(return_value={"utc_ns": 1, "monotonic_ns": 1})
    if registered:
        monkeypatch.setitem(flat._ACTIVE, id(attempt), attempt)
        monkeypatch.setitem(flat._BINDINGS, binding, attempt)
    monkeypatch.setattr(flat.facade, "_check_flat_leverage_control_v1", stamp)
    monkeypatch.setattr(source, "_check_v6", Mock())
    monkeypatch.setattr(source.control56, "held_native_writer_control_0056_v1", held)

    if permitted:
        await source._admit_writer_0056_v6(attempt, factories, roles)
    else:
        with pytest.raises(
            source.ControlledAccountSourceError, match="original_0056_Control_changed"
        ):
            await source._admit_writer_0056_v6(attempt, factories, roles)
    if registered:
        stamp.assert_called_once_with(attempt["control"], key=flat._CONTROL_KEY_V1)
    else:
        stamp.assert_not_called()


@pytest.mark.asyncio
async def test_forged_configuration_gate_and_legacy_leverage_reach_zero_http():
    from app.exchange.okx import native_demo_write_v2 as root
    from app.exchange.okx.errors import OkxPrivateApiError
    from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
    from tests.unit.test_demo_automation import configured_settings

    def reject_io(_request):
        pytest.fail("unowned configuration reached HTTP")

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(reject_io), trust_env=False
    ) as http:
        client = OkxDemoPrivateRestClient(http, settings=configured_settings())
        payload = {"instId": "BTC-USDT-SWAP", "lever": "5", "mgnMode": "isolated"}
        with pytest.raises(root.NativeDemoWriteError):
            await client._submit_native_demo_leverage_configuration_v1(
                payload, native_write_gate=object()
            )
        with pytest.raises(OkxPrivateApiError):
            await client.set_leverage(payload)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", (None, "shared_stop", "holder_exit"))
async def test_configuration_root_holds_transaction_through_tls_bytes_and_cleanup(
    failure,
):
    """Run exact Root primitives with foreign globals and a local transaction."""
    from app.exchange.okx import (
        native_demo_leverage_configuration_transport_v1 as native,
    )
    from app.exchange.okx import native_demo_write_v2 as write

    engine = create_engine("sqlite:///:memory:")
    session = AsyncSession()
    session.sync_session.bind = engine
    events, observed, responses, locks = [], {}, {}, []
    binding, gate = object(), object()
    journal = write._native_transport._ResponseDataJournalV2()
    record = {
        "binding": binding,
        "state": {"root_phase": "ROOT_RETAINED"},
        "phase": "retained",
        "received": journal,
        "gate": None,
        "configuration_purpose": write._LEVERAGE_CONFIGURATION_KEY_V1,
        "lock": RLock(),
        "tls_ready": False,
        "transport_taken": False,
        "attempted": False,
        "accepted": 0,
        "raw_calls": 0,
    }
    request = {"instId": "BTC-USDT-SWAP", "lever": "5", "mgnMode": "isolated"}
    raw = record["wire"] = canonical(request)
    response_bytes = b'{"code":"0","data":[]}'
    gates = {}

    def factory():
        return session

    factory.kw = {"bind": SimpleNamespace(sync_engine=engine)}

    class SSL:
        def write(self, body):
            assert body == raw
            events.append("plaintext")
            return len(body)

    class Socket:
        def write(self, body):
            assert body == b"synthetic ciphertext"
            events.append("ciphertext")

    class Client:
        async def _submit_native_demo_leverage_configuration_v1(
            self, payload, *, native_write_gate
        ):
            assert payload == request and native_write_gate is gate
            record["transport_taken"] = True
            await tls_ready(gate)
            assert ssl_write(gate, SSL(), raw) == len(raw)
            raw_write(gate, Socket(), b"synthetic ciphertext")
            journal.retain_headers(200, ((b"content-type", b"application/json"),))
            journal.retain_body(response_bytes)
            journal.retain_eof()
            finish(gate, True)

    ctx = SimpleNamespace(client=Client(), session_factory=factory)
    view = native.contracts.NativeLeverageConfigurationTransportViewV1(
        binding,
        ctx,
        "i",
        "a",
        raw,
        sha(raw),
        b"intent",
        b"attempt",
        b"",
        b"",
        b"",
        object(),
    )
    record["view"] = view

    def in_hold(actual):
        assert actual is record
        assert "holder_enter" in events and "holder_exit" not in events

    async def hold(actual, actual_session, *, key):
        assert actual is binding and actual_session is session
        assert key is write._LEVERAGE_CONFIGURATION_KEY_V1
        assert session.in_transaction()
        events.append("holder_enter")
        try:
            yield
        finally:
            assert session.in_transaction()
            events.append("holder_exit")
        if failure == "holder_exit":
            raise ValueError("private synthetic catalogue failure")

    async def lock(actual, actual_session, *, key):
        assert actual is binding and actual_session is session
        assert key is write._LEVERAGE_CONFIGURATION_KEY_V1
        in_hold(record)
        events.append("initial_lock" if not locks else "tls_lock")
        connection = session.sync_session.connection()
        locked = native.contracts.NativeLeverageConfigurationLockViewV1(
            binding,
            ctx,
            session,
            session.sync_session.get_transaction(),
            connection,
            connection.get_transaction(),
            (*range(9), len(locks)),
            None,
            "event",
            b"scope",
            view.intent_row_json,
            view.attempt_row_json,
            b"flat",
        )
        locks.append(locked)
        return locked

    def physical(actual, locked, *, key):
        assert actual is binding and locked is locks[-1]
        assert key is write._LEVERAGE_CONFIGURATION_KEY_V1
        in_hold(record)
        return view

    def create_gate(state, actual_session, actual_view, context):
        assert (state, actual_session, actual_view, context) == (
            record["state"],
            session,
            view,
            ctx,
        )
        in_hold(record)
        gates[gate] = record
        record["gate"] = gate
        return gate

    def retire_gate(actual):
        assert actual is gate and gates.pop(gate) is record
        assert record["unlocked"] is True
        assert not session.in_transaction()
        assert locks[0].connection.get_transaction() is None
        assert events[-1] == "holder_exit"
        events.append("gate_retired")

    async def stop():
        assert events[-1] == "gate_retired" and record["unlocked"] is True
        assert record["state"]["root_phase"] == "UNKNOWN"
        events.append("persistent_stop")

    root = SimpleNamespace(
        _LEVERAGE_CONFIGURATION_KEY_V1=write._LEVERAGE_CONFIGURATION_KEY_V1,
        _create_gate_record_v1=create_gate,
        _retire_gate=retire_gate,
        _GATES=gates,
        NativeDemoWriteError=write.NativeDemoWriteError,
    )
    helpers = {
        "_hold_native_leverage_configuration_transport_v1": hold,
        "_lock_native_leverage_configuration_v1": lock,
        "_check_native_leverage_configuration_physical_v1": physical,
        "_inhibit_native_leverage_configuration_v1": lambda actual, *, key: stop(),
    }
    hooks = {
        "_root": lambda: root,
        "_function": helpers.__getitem__,
        "_context": lambda actual: actual,
        "live_v1": lambda actual: (view, ctx, None),
    }
    require_lock = foreign_primitive_v1(native.require_lock_v1, hooks)
    hooks["require_lock_v1"] = require_lock
    hooks["_accept_lock_v1"] = foreign_primitive_v1(native._accept_lock_v1, hooks)
    post_tls = foreign_primitive_v1(native.lock_after_tls_v1, hooks)

    async def shared_stop(actual_session, *, action):
        assert actual_session is session and action == "configure_leverage"
        in_hold(record)
        events.append("shared_stop")
        if failure == "shared_stop":
            raise DemoAutomationSafetyError("private synthetic shared stop")

    def checked_gate(actual):
        assert actual is gate and gates[gate] is record
        require_lock(record)
        return record

    gate_hooks = {
        "_checked_gate": checked_gate,
        "_GATES": gates,
        "_native_leverage_configuration": SimpleNamespace(lock_after_tls_v1=post_tls),
        "_native_caller": SimpleNamespace(
            _lock_shared_native_write_control_v2=shared_stop
        ),
        "ssl": SimpleNamespace(SSLObject=SSL),
    }
    tls_ready, ssl_write, raw_write, finish = (
        foreign_primitive_v1(getattr(write._PhysicalWriteGateV2, name), gate_hooks)
        for name in (
            "tls_ready_after_locked_readback",
            "ssl_write",
            "raw_write",
            "finish",
        )
    )
    unknown = foreign_primitive_v1(native._unknown_v1, hooks)
    hooks["_unknown_v1"] = unknown
    mint = foreign_primitive_v1(
        native._mint_response_v1,
        {**hooks, "_OBSERVED": observed, "_RESPONSES": responses},
    )
    driver = foreign_primitive_v1(
        native._submit_v1,
        {
            **hooks,
            "_mint_response_v1": mint,
            "_inhibit_v1": foreign_primitive_v1(native._inhibit_v1, hooks),
            "charge_v1": lambda actual: None,
        },
    )

    try:
        deadline = asyncio.get_running_loop().time() + 5
        if failure is None:
            assert await driver(record, deadline) is record["observed"]
        else:
            with pytest.raises(
                write.NativeDemoWriteError,
                match="^native_leverage_configuration_send_or_readback_unknown$",
            ):
                await driver(record, deadline)
        wrote = failure != "shared_stop"
        assert events == [
            "holder_enter",
            "initial_lock",
            "tls_lock",
            "shared_stop",
            *(("plaintext", "ciphertext") if wrote else ()),
            "holder_exit",
            "gate_retired",
            *(("persistent_stop",) if failure is not None else ()),
        ]
        assert len(locks) == 2 and not gates
        assert record["accepted"] == (len(raw) if wrote else 0)
        assert record["raw_calls"] == int(wrote)
        assert record["state"]["root_phase"] == (
            "SPENT" if failure is None else "UNKNOWN"
        )
        assert journal.body_raw == (response_bytes if wrote else b"")
        assert journal.body_complete is wrote
        result = record["observed"]
        assert (result.exchange_code, result.response_sha256) == (
            ("0", sha(response_bytes)) if wrote else (None, None)
        )
        assert result.execution_authority is result.order_retry_authority is False
        with pytest.raises(ValueError):
            native.guard._function_pin(driver, {})
    finally:
        session.sync_session.close()
        engine.dispose()


@pytest.mark.parametrize(
    "echo,s_code,accepted",
    (
        ("5.0", "0", True),
        ("5", "0", True),
        ("5.00000001", "0", False),
        ("NaN", "0", False),
        ("5e0", "0", False),
        (5.0, "0", False),
        ("5.0", 0, False),
    ),
)
def test_native_leverage_raw_ack_uses_the_same_exact_decimal_echo(
    echo, s_code, accepted
):
    from app.exchange.okx.native_demo_transport_v2 import _ResponseDataJournalV2
    from app.trade_qualification import native_leverage_configuration_v1 as actor

    journal = _ResponseDataJournalV2()
    request = {"instId": "BTC-USDT-SWAP", "lever": "5", "mgnMode": "isolated"}
    row = {**request, "lever": echo, "posSide": "net", "sCode": s_code}
    raw = json.dumps({"code": "0", "data": [row]}).encode("utf-8")
    journal.retain_headers(200, ((b"content-type", b"application/json"),))
    journal.retain_body(raw)
    journal.retain_eof()
    binding, transport, observation = object(), object(), object()
    transport_state = {"observed": observation}
    state = {
        "binding": binding,
        "view": transport,
        "transport": transport_state,
        "request_json": canonical(request),
        "intent_id": "b" * 64,
    }
    response = actor.contracts.NativeLeverageConfigurationResponseViewV1(
        binding, transport, object(), observation, journal, transport_state
    )
    scanned = []
    receipt = foreign_primitive_v1(
        actor._response_receipt_v1,
        {"_source_scan": lambda original, body: scanned.append(body)},
    )
    if not accepted:
        with pytest.raises(
            (actor.NativeLeverageConfigurationError, PublicReceiptError)
        ):
            receipt(state, response)
        assert scanned == []
        return
    recorded = receipt(state, response)
    assert scanned == [recorded]
    evidence = decode(recorded)
    assert evidence["body_sha256"] == sha(raw)
    assert evidence["body_json"].encode("utf-8") == raw
    assert evidence["execution_authority"] is evidence["order_retry_authority"] is False
