"""Restricted-writer handoff and snapshot contracts without DB or venue I/O."""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.database.repositories import (
    native_stopped_demo_local_observation_0062_v1 as local,
)

AT = datetime(2026, 1, 5, 12, tzinfo=UTC)
UID = "30012345"
SCOPE = local.LedgerScope(
    environment="demo", account_id=UID, settlement_currency="USDT"
)
REVISIONS = [("BTC", 1, 1, "a" * 64), ("USDT", 0, 3, None)]


def observed(database_head="0062"):
    state = local.control.ControlState(
        scope=local.control.ControlScope("demo", UID),
        revision=2,
        owner_sha256=None,
        owner_epoch=0,
        lease_until=AT,
        pins=None,
        emergency_stop=True,
        arm_request_id=None,
        arm_expires_at=None,
        created_at=AT,
        updated_at=AT,
    )
    return local.locked.NativeLockedDemoControl0056V1(
        control=local.locked.ControlObservation(state, "b" * 64, AT),
        writer_catalog=None,
        server_incarnation_sha256="c" * 64,
        role_route_sha256="d" * 64,
        database_head=database_head,
    )


def snapshot():
    return {
        "observed_at": AT + timedelta(seconds=1),
        "current_stop": True,
        "shared": [
            {
                "id": 1,
                "control_revision": 9,
                "armed": False,
                "emergency_stop": True,
                "locked": True,
                "restart_latch_required": True,
                "lock_reasons": [
                    "emergency_stop_engaged",
                    "restart_requires_explicit_clear_stop",
                ],
                "active_trades": {},
                "no_active_operation": True,
                "updated_at": AT.isoformat(),
                "last_started_at": None,
                "last_completed_at": None,
                "sha256": "e" * 64,
            }
        ],
        "mirror": None,
        **dict.fromkeys(local._INVENTORY, 0),
    }


def test_stopped_snapshot_identity_compares_without_sample_time():
    raw = snapshot()
    proof = observed()
    before = local._observation(REVISIONS, raw, proof, SCOPE)
    raw["observed_at"] += timedelta(seconds=1)
    later = local._observation(REVISIONS, raw, proof, SCOPE)
    changed = local._observation([("USDT", 0, 4, None)], raw, proof, SCOPE)
    assert before == later
    assert before != changed
    assert before.observed_at < later.observed_at
    assert before.database_head == "0062"
    assert before.owner_only_verified is False and before.legacy_exposure is None
    assert before.shared_control_revision == 9
    assert before.scope_revisions == tuple(REVISIONS)
    assert before.mirror_checkpoint_sha256 is None
    assert before.inventory == tuple((name, 0) for name in sorted(local._INVENTORY))
    assert {"orders", "positions", "protective_orders", "trades"} <= set(
        before.owner_only_tables
    )
    assert before.control_event_sha256 == "b" * 64
    assert UID not in repr(before)


def test_database_0063_binds_complete_owner_projection_to_its_held_profile():
    exposure = dict.fromkeys(local._OWNER_ONLY, False)
    valid = snapshot() | {"legacy_exposure": exposure}
    result = local._observation(
        REVISIONS, valid, observed("0063"), SCOPE, database_head="0063"
    )
    assert result.database_head == "0063" and result.owner_only_verified is True
    assert result.legacy_exposure == tuple(
        (table, False) for table in local._OWNER_ONLY
    )
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(
            REVISIONS, valid, observed("0062"), SCOPE, database_head="0063"
        )
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(REVISIONS, valid, observed("0062"), SCOPE)
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(
            REVISIONS, snapshot(), observed("0063"), SCOPE, database_head="0063"
        )


@pytest.mark.parametrize("table", local._OWNER_ONLY)
def test_database_0063_refuses_any_observed_legacy_exposure(table):
    exposure = dict.fromkeys(local._OWNER_ONLY, False) | {table: True}
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(
            REVISIONS,
            snapshot() | {"legacy_exposure": exposure},
            observed("0063"),
            SCOPE,
            database_head="0063",
        )


@pytest.mark.parametrize(
    "exposure",
    [
        None,
        [],
        {},
        dict.fromkeys(local._OWNER_ONLY[1:], False),
        dict.fromkeys(local._OWNER_ONLY, False) | {"unknown": False},
        dict.fromkeys(local._OWNER_ONLY, False) | {"trades": 0},
        dict.fromkeys(local._OWNER_ONLY, False) | {"trades": "false"},
    ],
)
def test_database_0063_refuses_missing_malformed_or_coerced_projection(exposure):
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(
            REVISIONS,
            snapshot() | {"legacy_exposure": exposure},
            observed("0063"),
            SCOPE,
            database_head="0063",
        )


@pytest.mark.parametrize("key", local._INVENTORY)
def test_refuses_observed_or_unknown_exposure(key):
    for value in (1, None, False):
        with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
            local._observation(REVISIONS, snapshot() | {key: value}, observed(), SCOPE)


@pytest.mark.parametrize(
    "changes",
    [
        {"current_stop": False},
        {"shared": None},
        {"observed_at": AT - timedelta(seconds=1)},
    ],
)
def test_refuses_missing_or_conflicting_stop_and_clock(changes):
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(REVISIONS, snapshot() | changes, observed(), SCOPE)


def test_refuses_stop_with_unexpired_owner_lease():
    proof = observed()
    state = replace(
        proof.control.state,
        owner_epoch=1,
        owner_sha256="a" * 64,
        pins=local.control.ControlPins("b" * 64, "c" * 64, "d" * 64),
        lease_until=AT + timedelta(seconds=2),
    )
    proof = replace(proof, control=replace(proof.control, state=state))
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(REVISIONS, snapshot(), proof, SCOPE)


@pytest.mark.parametrize(
    "changes",
    [
        {"locked": False},
        {"active_trades": {"held": {}}},
        {"no_active_operation": False},
        {"last_started_at": AT.isoformat()},
    ],
)
def test_refuses_shared_inflight_or_missing_latch(changes):
    raw = snapshot()
    raw["shared"][0].update(changes)
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(REVISIONS, raw, observed(), SCOPE)


def test_mirror_checkpoint_does_not_accept_conflicting_uid_or_omit_missing_scope():
    raw = snapshot()
    mirror = {
        "id": 1,
        "status": "reconciled",
        "order_count": 0,
        "position_count": 0,
        "algo_order_count": 0,
        "no_error": True,
        "uid_sha256": local.sha(UID.encode("ascii")),
        "reconciled_at": AT.isoformat(),
        "updated_at": AT.isoformat(),
        "sha256": "f" * 64,
    }
    raw["mirror"] = [mirror]
    assert (
        local._observation(REVISIONS, raw, observed(), SCOPE).mirror_checkpoint_sha256
        == "f" * 64
    )
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(REVISIONS[:1], raw, observed(), SCOPE)
    mirror["uid_sha256"] = "0" * 64
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        local._observation(REVISIONS, raw, observed(), SCOPE)


@pytest.mark.asyncio
async def test_public_lookup_rejects_unregistered_selection_without_opening_writer():
    with pytest.raises(local.StoppedDemoLocalObservation0062Refused):
        await local.observe_stopped_demo_local_0062_v1(object())


@pytest.mark.asyncio
@pytest.mark.parametrize("database_head", ("0062", "0063"))
async def test_local_lookup_holds_exact_selected_writer_and_rolls_back(
    monkeypatch, database_head
):
    selection, writer, roles = object(), object(), object()
    tx = SimpleNamespace(rollback=AsyncMock())
    calls = []
    expected_profile = local.profiles.from_head(database_head)
    snapshot_sql = local._SNAPSHOT if database_head == "0062" else local._SNAPSHOT_0063
    has_owner_projection = database_head == "0063"
    expected_call = "public.ctcc_stopped_legacy_exposure_v63() AS legacy_exposure"
    assert snapshot_sql.text.count(expected_call) == int(has_owner_projection)

    @asynccontextmanager
    async def transaction():
        yield tx

    async def query(statement, args):
        calls.append((statement, args))
        if statement is local._SCOPES:
            return SimpleNamespace(all=lambda: REVISIONS)
        assert statement is snapshot_sql
        value = snapshot()
        if has_owner_projection:
            value["legacy_exposure"] = dict.fromkeys(local._OWNER_ONLY, False)
        return SimpleNamespace(mappings=lambda: SimpleNamespace(one=lambda: value))

    session = SimpleNamespace(
        begin=transaction,
        get_bind=lambda *, clause: writer,
        bind=SimpleNamespace(sync_engine=writer),
        execute=query,
    )

    @asynccontextmanager
    async def writer_factory():
        yield session

    plan = SimpleNamespace(
        environment="demo",
        settlement_currency="USDT",
        expected_uid=UID,
        expected_main_uid=UID,
    )
    selected = {
        "purpose_0056": local.selectors._RUNTIME_RESTART_OBSERVE_0062,
        "factories": SimpleNamespace(writer_factory=writer_factory),
        "source_roles_0056": roles,
        "evidence": SimpleNamespace(current_plan=plan, scope_config=plan),
    }

    def record(value):
        assert value is selection
        return selected

    @asynccontextmanager
    async def hold(factories, actual_session, scope, **args):
        assert factories is selected["factories"]
        assert actual_session is session
        assert scope == local.control.ControlScope("demo", UID)
        assert args == {
            "roles": roles,
            "purpose": local.locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION,
            "profile": expected_profile,
        }
        assert not calls
        yield local.locked.HeldNativeWriterControl0056V1(
            observed(database_head), args["purpose"], lambda: None, None
        )
        assert len(calls) == 2
        tx.rollback.assert_not_called()

    monkeypatch.setattr(local.selectors, "_record", record)
    monkeypatch.setattr(
        local.selectors,
        "_selection_database_profile_0056",
        lambda _: expected_profile,
    )
    monkeypatch.setattr(local.locked, "held_native_writer_control_0056_v1", hold)
    result = await local.observe_stopped_demo_local_0062_v1(selection)
    assert result.inventory == tuple((name, 0) for name in local._INVENTORY)
    assert result.database_head == database_head
    assert result.owner_only_verified is has_owner_projection
    assert calls == [
        (local._SCOPES, {"uid": UID}),
        (snapshot_sql, {"uid": UID, "control_revision": 2}),
    ]
    tx.rollback.assert_awaited_once_with()
