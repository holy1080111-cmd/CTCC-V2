"""Offline only: no Control owner, database lease or OKX I/O."""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
import pytest

from app.demo_automation import DemoAutomationSafetyError
from app.demo_automation import native_caller_v2 as caller
from app.demo_automation.native_requests_v2 import (
    CONFIGURE_LEVERAGE_CONFIRMATION_V1,
    NativeDemoConfigureLeverageRequestV1,
    NativeDemoConfigureLeverageResultV1,
)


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
