"""Persist and reopen the exact configured Demo account's restart stop."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from typing import Literal

from app.core import native_locked_demo_control_0056_v1 as locked
from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import native_database_profile_v1 as profiles
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_qualification import demo_control as control


class NativeAccountRestartRecovery0056Error(ValueError):
    """Redacted refusal without private account state or database details."""


class NativeAccountRestartRecovery0056Uncertain(NativeAccountRestartRecovery0056Error):
    """An attempted commit or its readback requires independent observation."""


@dataclass(frozen=True, slots=True)
class NativeAccountRestartRecovery0056V1:
    status: Literal["STOP_PERSISTED", "STOP_OBSERVED"]
    revision: int
    control_event_sha256: str
    database_head: Literal["0056", "0057", "0058", "0059", "0062", "0063"] = field(
        default="0056"
    )
    emergency_stop: Literal[True] = field(default=True, init=False)
    armed: Literal[False] = field(default=False, init=False)
    positions_reconciled: Literal[False] = field(default=False, init=False)
    startup_admission: Literal[False] = field(default=False, init=False)
    execution_authority: Literal[False] = field(default=False, init=False)
    admission: Literal["DENY"] = field(default="DENY", init=False)


def _need(value: bool) -> None:
    if value is not True:
        raise NativeAccountRestartRecovery0056Error(
            "db0056_account_restart_recovery_refused"
        ) from None


def _uncertain() -> None:
    raise NativeAccountRestartRecovery0056Uncertain(
        "db0056_account_restart_recovery_uncertain_reconcile_only"
    ) from None


def _stopped(state: control.ControlState) -> bool:
    return (
        state.emergency_stop is True
        and state.arm_request_id is None
        and state.arm_expires_at is None
    )


async def _stop_locked(session, factories, roles, scope, *, profile=profiles.DB0056):
    async with locked.held_native_writer_control_0056_v1(
        factories,
        session,
        scope,
        roles=roles,
        purpose=locked.NativeWriterControlPurpose0056.RECOVERY_STOP,
        **profiles.arguments(profile),
    ) as held:
        observation = held.observation.control
        before, previous_event = observation.state, observation.event_sha256
        if _stopped(before):
            return False, before, previous_event
        observed_at = observation.observed_at
        command = control.digest(
            control.canonical(
                ["ctcc.demo.account_restart_recovery.0056.v1", previous_event]
            )
        )
        stop = replace(
            before,
            revision=before.revision + 1,
            emergency_stop=True,
            arm_request_id=None,
            arm_expires_at=None,
            lease_until=max(observed_at, before.lease_until),
            updated_at=observed_at,
        )
        _need(
            _stopped(stop)
            and stop.revision == before.revision + 1
            and stop.owner_epoch == before.owner_epoch
            and stop.owner_sha256 == before.owner_sha256
            and stop.pins == before.pins
        )
        event = await locked.DemoControlRepository._store(
            session,
            held._control_row_for_restart(),
            stop,
            command_id=command,
            action="estop",
            previous_sha256=previous_event,
        )
        held.check_held()
        await locked.DemoControlRepositoryV2.verify_historical_binding(
            session, stop, event
        )
        held.check_held()
        return True, stop, event


async def _observe_stop(factories, roles, scope, *, profile=profiles.DB0056):
    async with (
        factories.writer_factory() as session,
        session.begin(),
        locked.held_native_writer_control_0056_v1(
            factories,
            session,
            scope,
            roles=roles,
            purpose=locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION,
            **profiles.arguments(profile),
        ) as held,
    ):
        proof = held.observation
    observation = proof.control
    _need(
        observation.state.scope == scope
        and _stopped(observation.state)
        and proof.issuance_authority is proof.execution_authority is False
    )
    return observation


async def _recover_selected(selection, *, reconcile_only: bool):
    selected = selectors._record(selection)
    factories = selected["factories"]
    profile = selectors._selection_database_profile_0056(selection)
    if profile is profiles.DB0059:
        _need(selected["purpose_0056"] is selectors._RUNTIME_RESTART_STOP_0059)
        roles = selected["source_roles_0056"]
    elif profile in (profiles.DB0062, profiles.DB0063):
        _need(
            reconcile_only is True
            and selected["purpose_0056"] is selectors._RUNTIME_RESTART_OBSERVE_0062
        )
        roles = selected["source_roles_0056"]
    else:
        roles = selection.source_roles_0056
    scope = control.ControlScope("demo", selection.scope_config.expected_uid)
    expected = None
    attempted = False
    try:
        if not reconcile_only:
            async with factories.writer_factory() as session:
                tx = await session.begin()
                changed, state, event = await _stop_locked(
                    session, factories, roles, scope, **profiles.arguments(profile)
                )
                _need(selectors._record(selection) is selected)
                expected = (state, event)
                if changed:
                    attempted = True
                    await tx.commit()
                else:
                    await tx.rollback()
        readback = await _observe_stop(
            factories, roles, scope, **profiles.arguments(profile)
        )
        _need(selectors._record(selection) is selected)
        actual = (readback.state, readback.event_sha256)
        _need(expected is None or actual == expected)
        return NativeAccountRestartRecovery0056V1(
            "STOP_PERSISTED" if attempted else "STOP_OBSERVED",
            readback.state.revision,
            readback.event_sha256,
            database_head=profiles.head(profile),
        )
    except (Exception, asyncio.CancelledError):
        if attempted:
            _uncertain()
        raise


async def recover_configured_account_restart_0056_v1(
    instrument_id: str, *, reconcile_only: bool
) -> NativeAccountRestartRecovery0056V1:
    """Use the original signed selector; external position checks stay separate."""
    return await _recover_configured_restart(
        instrument_id, reconcile_only=reconcile_only, recovery_only=False
    )


async def recover_configured_account_restart_0059_v1(
    instrument_id: str, *, reconcile_only: bool
) -> NativeAccountRestartRecovery0056V1:
    """Select only the physical recovery-only profile and preserve its durable Stop."""
    return await _recover_configured_restart(
        instrument_id, reconcile_only=reconcile_only, recovery_only=True
    )


async def recover_configured_account_restart_0062_v1(
    instrument_id: str, *, reconcile_only: bool
) -> NativeAccountRestartRecovery0056V1:
    """Read the persisted account Stop on a supported stopped successor."""
    _need(reconcile_only is True)
    return await _recover_configured_restart(
        instrument_id,
        reconcile_only=True,
        recovery_only=False,
        post_configuration_0062=True,
    )


async def _recover_configured_restart(
    instrument_id, *, reconcile_only, recovery_only, post_configuration_0062=False
):
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        require_manual_demo_recovery_only_settings_0059_v1,
    )
    from app.demo_automation.native_source_only_v1 import _dispose

    _need(type(reconcile_only) is bool)
    _need(
        type(recovery_only) is bool
        and type(post_configuration_0062) is bool
        and not (recovery_only and post_configuration_0062)
        and (not post_configuration_0062 or reconcile_only is True)
    )
    selection = factories = result = None
    failure = False
    try:
        settings = _configured_restart_settings_0056(instrument_id)
        if recovery_only or post_configuration_0062:
            require_manual_demo_recovery_only_settings_0059_v1(settings)
        client = OkxDemoPrivateRestClient(settings=settings)
        with client.pinned_read_session() as lease:
            if post_configuration_0062:
                selection = await selectors._select_configured_demo_runtime_restart_identity_0062_v1(
                    private_client=client,
                    read_session=lease,
                    instrument_ids=(instrument_id,),
                )
            elif recovery_only:
                selection = await selectors._select_configured_demo_runtime_restart_identity_0059_v1(
                    private_client=client,
                    read_session=lease,
                    instrument_ids=(instrument_id,),
                )
            else:
                selection = await selectors._select_configured_demo_runtime_identity_v2(
                    private_client=client,
                    read_session=lease,
                    instrument_ids=(instrument_id,),
                    history_only=True,
                )
            factories = selectors._SELECTIONS[selection]["factories"]
            result = await _recover_selected(selection, reconcile_only=reconcile_only)
    except (NativeAccountRestartRecovery0056Error, asyncio.CancelledError):
        failure = True
        raise
    except Exception:  # noqa: BLE001 -- redact private source and route data
        failure = True
        if result is not None and result.status == "STOP_PERSISTED":
            _uncertain()
        _need(False)
    finally:
        try:
            await _dispose(selection, factories)
        except (Exception, asyncio.CancelledError):  # noqa: BLE001 -- preserve primary outcome
            if not failure:
                if result is not None and result.status == "STOP_PERSISTED":
                    _uncertain()
                _need(False)
    return result


def _configured_restart_settings_0056(instrument_id):
    """Manual startup and read-only source observation retain distinct policies."""
    from app.config.settings import get_settings
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        require_manual_demo_settings_0056_v1,
    )
    from app.demo_automation import native_source_only_v1 as source_only

    settings = get_settings()
    if getattr(settings, "ctcc_native_demo_manual_lifespan_0056_v1", False) is True:
        require_manual_demo_settings_0056_v1(settings)
        _need(
            settings.okx_demo_credentials_configured is True
            and settings.okx_demo_rest_base_url == source_only._ORIGIN
            and settings.okx_demo_read_max_retries == 0
            and type(instrument_id) is str
            and instrument_id in settings.okx_demo_allowed_symbol_list
        )
        return settings
    return source_only._settings(instrument_id)
