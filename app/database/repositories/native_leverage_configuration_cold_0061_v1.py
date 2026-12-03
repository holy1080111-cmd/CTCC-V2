"""Stopped DB0061 recovery of an expired prepared configuration with no attempt."""

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import native_locked_demo_control_0056_v1 as locked_control
from app.database.models.qualification_ledger import QualificationAccountScope
from app.database.repositories import native_leverage_configuration_v55 as existing
from app.database.repositories.qualification_ledger import QualificationLedgerRepository
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
    _profile_for_original_roles_0056,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_leverage_configuration_cold_schema_v61 as schema
from app.domain.source_primitives import canonical, decode, sha
from app.trade_qualification import demo_control as control
from app.trade_qualification.reservations import LedgerScope

_INTENT = text("""
SELECT * FROM public.qualification_leverage_configuration_intents_v1
WHERE environment=:environment AND account_id=:account_id
  AND settlement_currency=:settlement_currency AND intent_id=:intent_id
FOR UPDATE
""")
_ATTEMPT = text("""
SELECT attempt_id FROM public.qualification_leverage_configuration_attempts_v1
WHERE intent_id=:intent_id LIMIT 2
""")
_RESULT = text("""
SELECT * FROM public.qualification_leverage_configuration_results_v1
WHERE intent_id=:intent_id ORDER BY result_sequence LIMIT 2
""")
_INSERT = text("""
INSERT INTO public.qualification_leverage_configuration_results_v1
 (result_id,intent_id,attempt_id,environment,account_id,settlement_currency,
  account_revision,previous_ledger_revision,ledger_revision,result_sequence,
  previous_phase,phase,result_json)
VALUES (:result_id,:intent_id,NULL,:environment,:account_id,:settlement_currency,
  :account_revision,:previous_ledger_revision,:ledger_revision,1,
  'prepared','not_sent',:result_json)
""")
_LOCK_SHARED = text("LOCK TABLE public.demo_automation_state IN SHARE MODE")
_GUARD = text("""
SELECT p.prosrc,p.prosecdef,p.proleakproof,l.lanname,p.proconfig
FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_language l ON l.oid=p.prolang
WHERE p.oid='public.qualification_leverage_configuration_guard_v55()'::regprocedure
""")
_SHARED = text("""
SELECT id, control_revision, armed, emergency_stop, locked, restart_latch_required
FROM public.demo_automation_state ORDER BY id LIMIT 2
""")
_LATER_CONTROL = text(f"""
SELECT control_revision,action,previous_sha256,event_sha256,state_sha256,event_json
FROM public.demo_control_journal
WHERE environment=:environment AND account_id=:account_id
  AND control_revision BETWEEN :recorded_revision AND :held_revision
ORDER BY control_revision LIMIT {schema.MAX_CONTROL_REVISIONS + 2}
""")
_SETTINGS = tuple(
    map(
        text,
        (
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
            "SET LOCAL search_path TO pg_catalog,public,pg_temp",
            "SET LOCAL TIME ZONE 'UTC'",
            "SET LOCAL synchronous_commit='on'",
            "SET LOCAL lock_timeout='1000ms'",
            "SET LOCAL statement_timeout='1000ms'",
        ),
    )
)


class NativeLeverageColdConfigurationRefused(ValueError):
    """The exact stopped writer or durable original proof could not be verified."""


class NativeLeverageColdConfigurationUncertain(RuntimeError):
    """Commit or final readback is uncertain. Only observation is appropriate."""


def _need(condition):
    if condition is not True:
        raise NativeLeverageColdConfigurationRefused(
            "native_leverage_cold_configuration_refused"
        ) from None


@dataclass(frozen=True, slots=True, repr=False)
class NativeLeverageColdConfigurationReadbackV1:
    intent_id: str
    result_id: str
    ledger_revision: int
    control_event_sha256: str
    result_recorded_at: datetime
    observed_at: datetime
    classification: Literal["not_sent"] = field(default="not_sent", init=False)
    account_complete: Literal[False] = field(default=False, init=False)
    execution_authority: Literal[False] = field(default=False, init=False)
    order_retry_authority: Literal[False] = field(default=False, init=False)


@dataclass(frozen=True, slots=True, repr=False)
class _LockedConfiguration:
    scope: dict
    intent: dict
    attempts: tuple
    results: tuple
    state: control.ControlState
    event: str
    shared_revision: int
    writer: tuple
    historical_stop: tuple[control.ControlState, str] | None = None


def _scope_args(scope, intent_id):
    return {
        "environment": scope.environment,
        "account_id": scope.account_id,
        "settlement_currency": scope.settlement_currency,
        "intent_id": intent_id,
    }


def _document(value, identity, maximum):
    _need(type(value) is str)
    raw = value.encode("utf-8")
    data = decode(raw, maximum)
    _need(type(data) is dict and sha(raw) == identity and canonical(data) == raw)
    return data


def _expired_stop(state, sampled):
    return (
        type(state) is control.ControlState
        and state.emergency_stop is True
        and state.arm_request_id is state.arm_expires_at is None
        and state.updated_at <= sampled
        and state.lease_until < sampled
    )


def _original(config):
    """Confirm exact original retained identity before evaluating the new transition."""
    intent, locked = config.intent, config.scope
    core = _document(intent["core_json"], intent["intent_id"], 16384)
    source = _document(intent["source_json"], intent["source_sha256"], 1048576)
    plan = _document(intent["plan_json"], intent["plan_sha256"], 32768)
    request = _document(intent["request_json"], intent["request_sha256"], 2048)
    scope = [
        locked[key] for key in ("environment", "account_id", "settlement_currency")
    ]
    original = {
        name: intent[name]
        for name in (
            "account_revision",
            "previous_ledger_revision",
            "ledger_revision",
            "claims_sha256",
            "control_revision",
            "control_event_sha256",
            "source_sha256",
            "plan_sha256",
            "request_sha256",
        )
    }
    original.update(
        schema_version="ctcc.native_leverage_configuration.intent.v1",
        scope=scope,
        original_expires_at=intent["original_expires_at"],
        execution_authority=False,
        order_retry_authority=False,
    )
    _need(
        set(core) == {*original, "owner_sha256", "owner_epoch"}
        and all(
            canonical(core[name]) == canonical(value)
            for name, value in original.items()
        )
        and [
            intent[key] for key in ("environment", "account_id", "settlement_currency")
        ]
        == scope
        and scope[0] == "demo"
        and scope[2] == "USDT"
        and (config.state.scope.environment, config.state.scope.account_id)
        == tuple(scope[:2])
        and source.get("schema_version") == "ctcc.native_flat_leverage_source.v1"
        and source.get("scope") == scope
        and source.get("configuration_plan_sha256") == intent["plan_sha256"]
        and source.get("execution_authority")
        is source.get("order_retry_authority")
        is False
        and source.get("account_complete")
        is source.get("account_revision_issued")
        is False
        and plan.get("schema_version")
        == "ctcc.native_flat_leverage_configuration.plan.v1"
        and plan.get("action") == "SET_LEVERAGE"
        and plan.get("request_sha256") == intent["request_sha256"]
        and type(plan.get("configured_leverage"))
        is type(plan.get("target_leverage"))
        is int
        and plan["configured_leverage"] != plan["target_leverage"]
        and request.get("lever") == str(plan["target_leverage"])
        and request.get("mgnMode") == "isolated"
        and intent["account_revision"] == locked["account_revision"]
        and intent["claims_sha256"] == locked["claims_sha256"]
        and config.writer[3] == intent["db_role_oid"]
        and config.state.revision > intent["control_revision"]
        and config.state.owner_sha256 == core.get("owner_sha256")
        and config.state.owner_epoch == core.get("owner_epoch")
        and datetime.fromisoformat(intent["db_recorded_at"])
        < datetime.fromisoformat(intent["original_expires_at"])
        < config.writer[9]
        and _expired_stop(config.state, config.writer[9])
        and not config.attempts
    )


def _result_document(config, *, control_revision, control_event, control_state_sha):
    intent = config.intent
    return canonical(
        {
            "schema_version": "ctcc.native_leverage_configuration.result.v1",
            "cold_recovery_schema": schema.COLD_RECOVERY_SCHEMA,
            "intent_id": intent["intent_id"],
            "attempt_id": None,
            "request_sha256": intent["request_sha256"],
            "source_sha256": intent["source_sha256"],
            "plan_sha256": intent["plan_sha256"],
            "original_control_event_sha256": intent["control_event_sha256"],
            "current_control_revision": control_revision,
            "current_control_event_sha256": control_event,
            "current_control_state_sha256": control_state_sha,
            "original_writer_role_oid": intent["db_role_oid"],
            "classification": "not_sent",
            "account_revision": intent["account_revision"],
            "previous_ledger_revision": intent["ledger_revision"],
            "ledger_revision": intent["ledger_revision"] + 1,
            "result_sequence": 1,
            "previous_phase": "prepared",
            "execution_authority": False,
            "order_retry_authority": False,
        }
    )


def _state_sha(state):
    return control.digest(control.canonical(control.document(state)))


def _prepared(config):
    _original(config)
    _need(
        config.intent["phase"] == "prepared"
        and config.intent["latest_result_sequence"] == 0
        and config.scope["ledger_revision"] == config.intent["ledger_revision"]
        and not config.results
        and config.state.revision - config.intent["control_revision"]
        <= schema.MAX_CONTROL_REVISIONS
    )
    return _result_document(
        config,
        control_revision=config.state.revision,
        control_event=config.event,
        control_state_sha=_state_sha(config.state),
    )


def _terminal(config):
    _original(config)
    original = config.intent
    _need(
        config.intent["phase"] == "not_sent"
        and config.intent["latest_result_sequence"] == 1
        and config.scope["ledger_revision"] == original["ledger_revision"] + 1
        and len(config.results) == 1
    )
    result = config.results[0]
    recorded_at = datetime.fromisoformat(result["db_recorded_at"])
    recorded_stop, recorded_event = config.historical_stop or (
        config.state,
        config.event,
    )
    body = _result_document(
        config,
        control_revision=recorded_stop.revision,
        control_event=recorded_event,
        control_state_sha=_state_sha(recorded_stop),
    )
    _need(
        result["result_id"] == sha(body)
        and result["result_json"].encode("utf-8") == body
        and result["intent_id"] == original["intent_id"]
        and result["attempt_id"] is None
        and all(
            result[key] == original[key]
            for key in (
                "environment",
                "account_id",
                "settlement_currency",
                "account_revision",
                "db_role_oid",
            )
        )
        and result["previous_phase"] == "prepared"
        and result["phase"] == "not_sent"
        and result["result_sequence"] == 1
        and result["previous_ledger_revision"] == original["ledger_revision"]
        and result["ledger_revision"] == config.scope["ledger_revision"]
        and result["db_transaction_id"] != original["db_transaction_id"]
        and datetime.fromisoformat(original["original_expires_at"])
        < recorded_at
        <= config.writer[9]
        and 1
        <= recorded_stop.revision - original["control_revision"]
        <= schema.MAX_CONTROL_REVISIONS
        and _expired_stop(recorded_stop, recorded_at)
    )
    return result, recorded_at


def _validate_selection(selected, roles, scope, intent_id):
    profile = profiles.from_head("0061")
    _need(
        type(selected) is ConfiguredNativeDemoFactoriesV2
        and _profile_for_original_roles_0056(roles) is profile
        and type(scope) is LedgerScope
        and scope.environment == "demo"
        and scope.settlement_currency == "USDT"
        and type(intent_id) is str
        and len(intent_id) == 64
        and all(char in "0123456789abcdef" for char in intent_id)
    )
    return profile


@asynccontextmanager
async def _hold(selected, roles, session, scope, profile):
    engine = selected.writer_factory.kw["bind"]
    _need(
        type(session) is AsyncSession
        and session.in_transaction()
        and not session.in_nested_transaction()
        and session.bind is engine
        and session.get_bind(mapper=QualificationAccountScope) is engine.sync_engine
        and all(
            session.get_bind(clause=statement) is engine.sync_engine
            for statement in (
                *_SETTINGS,
                _INTENT,
                _ATTEMPT,
                _RESULT,
                _INSERT,
                _LOCK_SHARED,
                _SHARED,
                _GUARD,
                _LATER_CONTROL,
                existing._META_SQL,
            )
        )
    )
    for statement in _SETTINGS:
        await session.execute(statement)
    purpose = locked_control.NativeWriterControlPurpose0056.COLD_CONFIGURATION
    async with locked_control.held_native_writer_control_0056_v1(
        selected,
        session,
        control.ControlScope(scope.environment, scope.account_id),
        roles=roles,
        purpose=purpose,
        profile=profile,
    ) as held:
        _need(held.purpose is purpose and held.observation.database_head == "0061")
        held.check_held()
        await _check_catalog(session, profile, held)
        yield held
        await _check_catalog(session, profile, held)


async def _check_catalog(session, profile, held):
    held.check_held()
    actual = await locked_control.writer56.observe_restricted_readwrite_writer_0056_v1(
        session, profile=profile
    )
    _need(actual == held.observation.writer_catalog)
    source, security_definer, leakproof, language, settings = (
        await session.execute(_GUARD)
    ).one()
    _need(
        source == schema.upgrade_statements()[0].split("$f$")[1]
        and security_definer is leakproof is False
        and language == "plpgsql"
        and settings == ["search_path=pg_catalog, public, pg_temp"]
    )
    held.check_held()


def _negative_stop_suffix(records, state, event, recorded_revision):
    """Reopen the result's historical Stop within the currently verified lineage."""
    _need(
        0 < state.revision - recorded_revision <= schema.MAX_CONTROL_REVISIONS
        and len(records) == state.revision - recorded_revision + 1
    )
    previous = last_state = historical = None
    for revision, item in enumerate(records, recorded_revision):
        number, action, prior, event_sha, state_sha, raw = item
        value = decode(raw.encode("ascii"), 12288)
        entry = control.decode(control.canonical(value["state"]))
        _need(
            number == entry.revision == revision
            and action == value["action"]
            and action in ("estop", "disarm")
            and value["previous_sha256"] == prior
            and raw == control.canonical(value)
            and control.digest(raw) == event_sha
            and _state_sha(entry) == state_sha
            and entry.scope == state.scope
            and entry.owner_sha256 == state.owner_sha256
            and entry.owner_epoch == state.owner_epoch
            and entry.pins == state.pins
            and entry.emergency_stop is True
            and entry.arm_request_id is entry.arm_expires_at is None
            and (previous is None or prior == previous)
        )
        if historical is None:
            historical = (entry, event_sha)
        previous, last_state = event_sha, entry
    _need(historical is not None and last_state == state and previous == event)
    return historical


async def _historical_stop(session, scope, results, state, event):
    if len(results) != 1:
        return None
    result = results[0]
    raw = result["result_json"].encode("utf-8")
    body = decode(raw, 262144)
    if body.get("cold_recovery_schema") != schema.COLD_RECOVERY_SCHEMA:
        return None
    revision = body.get("current_control_revision")
    _need(type(revision) is int and 0 < revision <= state.revision)
    if revision == state.revision:
        return None
    records = (
        await session.execute(
            _LATER_CONTROL,
            {
                "environment": scope.environment,
                "account_id": scope.account_id,
                "recorded_revision": revision,
                "held_revision": state.revision,
            },
        )
    ).all()
    return _negative_stop_suffix(records, state, event, revision)


async def _snapshot(selected, session, scope, intent_id, held):
    ledger = QualificationLedgerRepository(
        selected.writer_factory, clock=lambda: datetime.now(UTC)
    )
    row = await ledger._locked(session, scope)
    held.check_held()
    await session.refresh(row)
    args = _scope_args(scope, intent_id)
    intent = (await session.execute(_INTENT, args)).mappings().one()
    attempts = tuple((await session.scalars(_ATTEMPT, {"intent_id": intent_id})).all())
    results = tuple(
        (await session.execute(_RESULT, {"intent_id": intent_id})).mappings().all()
    )
    await session.execute(_LOCK_SHARED)
    shared = (await session.execute(_SHARED)).all()
    _need(len(shared) == 1)
    identifier, revision, armed, stopped, locked, restart = shared[0]
    _need(
        identifier == 1
        and type(revision) is int
        and revision > 0
        and armed is False
        and stopped is locked is restart is True
    )
    ctl = held.observation.control
    control_row = await locked_control.DemoControlRepository._locked(
        session, ctl.state.scope
    )
    await session.refresh(control_row)
    state, event = await locked_control.DemoControlRepositoryV2._snapshot(
        session, control_row
    )
    _need(state == ctl.state and event == ctl.event_sha256)
    historical = await _historical_stop(session, scope, results, state, event)
    metadata = existing._metadata(
        tuple((await session.execute(existing._META_SQL)).one())
    )
    held.check_held()
    return _LockedConfiguration(
        decode(
            existing._row(
                {name: getattr(row, name) for name in existing._SCOPE_NAMES},
                existing._SCOPE_NAMES,
            )
        ),
        decode(existing._row(dict(intent), existing._INTENT_NAMES), 2097152),
        attempts,
        tuple(
            decode(existing._row(dict(result), existing._RESULT_NAMES), 524288)
            for result in results
        ),
        state,
        event,
        revision,
        metadata,
        historical,
    )


async def _write_result(session, scope, intent_id, before, raw):
    await session.execute(
        _INSERT,
        {
            **_scope_args(scope, intent_id),
            "account_revision": before.scope["account_revision"],
            "previous_ledger_revision": before.scope["ledger_revision"],
            "ledger_revision": before.scope["ledger_revision"] + 1,
            "result_id": sha(raw),
            "result_json": raw.decode("ascii"),
        },
    )


async def _readback(
    selected, roles, scope, intent_id, profile, *, committed=None, writer_session=None
):
    async with (
        selected.writer_factory() as session,
        session.begin(),
        _hold(selected, roles, session, scope, profile) as held,
    ):
        _need(session is not writer_session)
        read = await _snapshot(selected, session, scope, intent_id, held)
        terminal, recorded_at = _terminal(read)
        _need(read.writer[8] != terminal["db_transaction_id"])
        if committed is not None:
            _need(
                read.scope == committed.scope
                and read.intent == committed.intent
                and read.attempts == committed.attempts
                and read.results == committed.results
                and read.shared_revision == committed.shared_revision
                and read.state == committed.state
                and read.event == committed.event
                and read.writer[:7] == committed.writer[:7]
                and read.writer[8] != committed.writer[8]
                and committed.writer[9] <= read.writer[9]
            )
        value = NativeLeverageColdConfigurationReadbackV1(
            intent_id,
            terminal["result_id"],
            terminal["ledger_revision"],
            read.event if read.historical_stop is None else read.historical_stop[1],
            recorded_at,
            read.writer[9],
        )
    return value


async def reconcile_expired_prepared_leverage_configuration_0061_v1(
    selected, roles, scope, intent_id
):
    """Append once using the actual stopped writer, then independently read back."""
    attempted = False
    try:
        profile = _validate_selection(selected, roles, scope, intent_id)
        async with selected.writer_factory() as session:
            transaction = await session.begin()
            async with _hold(selected, roles, session, scope, profile) as held:
                before = await _snapshot(selected, session, scope, intent_id, held)
                raw = _prepared(before)
                await _write_result(session, scope, intent_id, before, raw)
                after = await _snapshot(selected, session, scope, intent_id, held)
                result, at = _terminal(after)
                _need(
                    after.intent
                    == {
                        **before.intent,
                        "phase": "not_sent",
                        "latest_result_sequence": 1,
                    }
                    and after.scope
                    == {
                        **before.scope,
                        "ledger_revision": result["ledger_revision"],
                        "updated_at": result["db_recorded_at"],
                    }
                    and after.state == before.state
                    and after.event == before.event
                    and after.shared_revision == before.shared_revision
                    and after.writer[:9] == before.writer[:9]
                    and result["result_id"] == sha(raw)
                    and (result["db_backend_pid"], result["db_transaction_id"])
                    == after.writer[7:9]
                    and before.writer[9] <= at <= after.writer[9]
                )
            attempted = True
            await transaction.commit()
        return await _readback(
            selected,
            roles,
            scope,
            intent_id,
            profile,
            committed=after,
            writer_session=session,
        )
    except (Exception, asyncio.CancelledError) as error:
        if attempted:
            raise NativeLeverageColdConfigurationUncertain(
                "native_leverage_cold_configuration_readback_required"
            ) from None
        if isinstance(error, asyncio.CancelledError):
            raise
        _need(False)


async def observe_expired_prepared_leverage_configuration_0061_v1(
    selected, roles, scope, intent_id
):
    """Verify a durable cold terminal after an uncertain result without writing."""
    try:
        profile = _validate_selection(selected, roles, scope, intent_id)
        return await _readback(selected, roles, scope, intent_id, profile)
    except Exception:  # noqa: BLE001 -- refuse with a fixed code only.
        _need(False)
