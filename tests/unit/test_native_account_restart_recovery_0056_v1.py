"""Recovery commits only a stop and reopens the account independently."""

from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from app.core import native_account_restart_recovery_0056_v1 as subject
from app.database.repositories.demo_control import ControlObservation
from app.domain import native_database_profile_v1 as profiles
from app.trade_qualification import demo_control as control

_SCOPE = control.ControlScope("demo", "730005")
_AT = datetime(2026, 11, 14, tzinfo=UTC)
_PINS = control.ControlPins("1" * 64, "2" * 64, "3" * 64)


def _armed():
    acquired = control.acquire(
        None, scope=_SCOPE, owner_sha256="a" * 64, pins=_PINS, now=_AT
    )
    return control.advance(
        acquired,
        owner_sha256=acquired.owner_sha256,
        owner_epoch=acquired.owner_epoch,
        expected_revision=acquired.revision,
        action="arm_requested",
        command_id="b" * 64,
        now=_AT + timedelta(seconds=1),
        arm_expires_at=_AT + timedelta(seconds=10),
    )


async def test_expired_arm_is_durably_cleared_without_rebinding(monkeypatch):
    armed = _armed()
    now = _AT + timedelta(seconds=65)
    assert not armed.arm_intent_current(now)
    session, factories, roles = object(), object(), object()
    check_held = Mock()
    row = object()

    @asynccontextmanager
    async def verified(selected, actual_session, scope, *, roles, purpose):
        assert (selected, actual_session, scope) == (factories, session, _SCOPE)
        assert roles is expected_roles
        assert purpose is subject.locked.NativeWriterControlPurpose0056.RECOVERY_STOP
        yield SimpleNamespace(
            observation=SimpleNamespace(
                control=ControlObservation(armed, "c" * 64, now)
            ),
            check_held=check_held,
            _control_row_for_restart=lambda: row,
        )

    expected_roles = roles
    monkeypatch.setattr(subject.locked, "held_native_writer_control_0056_v1", verified)
    verify_lineage = AsyncMock()
    monkeypatch.setattr(
        subject.locked.DemoControlRepositoryV2,
        "verify_historical_binding",
        verify_lineage,
    )
    store = AsyncMock(return_value="d" * 64)
    monkeypatch.setattr(subject.locked.DemoControlRepository, "_store", store)
    changed, state, event = await subject._stop_locked(
        session, factories, roles, _SCOPE
    )
    assert changed and state.emergency_stop
    assert state.arm_request_id is state.arm_expires_at is None
    assert state.revision == armed.revision + 1 and state.lease_until == now
    assert (state.owner_epoch, state.owner_sha256, state.pins) == (
        armed.owner_epoch,
        armed.owner_sha256,
        armed.pins,
    )
    assert store.await_args.args == (session, row, state)
    assert (
        control._lineage_transition(armed, state, action="estop", command_id="e" * 64)
        == state
    )
    assert store.await_args.kwargs["previous_sha256"] == "c" * 64
    verify_lineage.assert_awaited_once_with(session, state, event)


@pytest.fixture
def operation(monkeypatch):
    trace = []
    tx = SimpleNamespace(commit=AsyncMock(), rollback=AsyncMock())

    class Session:
        begin = AsyncMock(return_value=tx)

        async def __aenter__(self):
            trace.append("open")
            return self

        async def __aexit__(self, *_):
            trace.append("close")

    selection = SimpleNamespace(
        source_roles_0056=object(),
        scope_config=SimpleNamespace(expected_uid=_SCOPE.account_id),
    )
    selected = {"factories": SimpleNamespace(writer_factory=Session)}
    state = control.stopped_genesis(_SCOPE, _AT)
    monkeypatch.setattr(subject.selectors, "_record", Mock(return_value=selected))
    monkeypatch.setattr(
        subject.selectors, "_selection_database_profile_0056", lambda _: profiles.DB0056
    )
    stage = AsyncMock(return_value=(True, state, "e" * 64))
    monkeypatch.setattr(subject, "_stop_locked", stage)

    async def read(*_, **_kwargs):
        trace.append("readback")
        return ControlObservation(state, "e" * 64, _AT)

    observation = AsyncMock(side_effect=read)
    monkeypatch.setattr(subject, "_observe_stop", observation)
    return SimpleNamespace(**locals())


@pytest.mark.parametrize(
    "changed,reconcile,status,trace",
    (
        (True, False, "STOP_PERSISTED", ["open", "close", "readback"]),
        (False, False, "STOP_OBSERVED", ["open", "close", "readback"]),
        (False, True, "STOP_OBSERVED", ["readback"]),
    ),
)
async def test_reopens_committed_stop_and_stays_deny(
    operation, changed, reconcile, status, trace
):
    operation.stage.return_value = changed, operation.state, "e" * 64
    result = await subject._recover_selected(
        operation.selection, reconcile_only=reconcile
    )
    assert result.status == status and operation.trace == trace
    assert result.admission == "DENY"
    assert (
        result.armed is result.positions_reconciled is result.startup_admission is False
    )
    assert operation.tx.commit.await_count == changed
    assert operation.tx.rollback.await_count == (not changed and not reconcile)


@pytest.mark.parametrize("phase", ["commit", "readback"])
async def test_commit_unknown_never_retries(operation, phase):
    failure = operation.tx.commit if phase == "commit" else operation.observation
    failure.side_effect = OSError("private data")
    with pytest.raises(
        subject.NativeAccountRestartRecovery0056Uncertain, match="reconcile_only"
    ):
        await subject._recover_selected(operation.selection, reconcile_only=False)
    operation.stage.assert_awaited_once()
    operation.tx.commit.assert_awaited_once()
    assert operation.observation.await_count == (phase == "readback")


async def test_post_configuration_restart_only_observes_original_stop(
    operation, monkeypatch
):
    monkeypatch.setattr(
        subject.selectors,
        "_selection_database_profile_0056",
        lambda _: profiles.DB0062,
    )
    operation.selected["purpose_0056"] = subject.selectors._RUNTIME_RESTART_OBSERVE_0062
    operation.selected["source_roles_0056"] = operation.selection.source_roles_0056
    result = await subject._recover_selected(operation.selection, reconcile_only=True)
    assert result.status == "STOP_OBSERVED" and result.database_head == "0062"
    assert result.emergency_stop is True and result.admission == "DENY"
    operation.stage.assert_not_awaited()
    operation.tx.commit.assert_not_awaited()
    operation.observation.assert_awaited_once_with(
        operation.selected["factories"],
        operation.selection.source_roles_0056,
        operation.state.scope,
        profile=profiles.DB0062,
    )
    with pytest.raises(subject.NativeAccountRestartRecovery0056Error):
        await subject._recover_selected(operation.selection, reconcile_only=False)
    operation.stage.assert_not_awaited()
