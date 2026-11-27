"""Declared control arithmetic/privilege negatives, never an actual Live Arm."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from weakref import ref

import pytest

from app.database.repositories import native_live_operator_control_v1 as subject
from app.domain import native_live_ledger_schema_v1 as ledger_schema
from app.domain import native_live_operator_control_schema_v1 as spec
from app.domain.source_primitives import canonical, sha
from app.exchange.okx import native_live_write_v1 as physical
from app.okx_live import owned_qualification_v1 as qualification
from tests.native_live_postsubmit_fixtures_v1 import intent

NOW = datetime(2026, 11, 20, tzinfo=UTC)


def request(action="prepare", **changes):
    value = subject.LiveOperatorControlRequestV1(
        action,
        object(),
        None,
        "123456",
        "123450",
        "a" * 64,
        "b" * 64,
        "c" * 64,
        "d" * 64,
        None,
        None,
        None,
        NOW + timedelta(seconds=180),
        (Decimal("0.25"), Decimal("0.25"), Decimal(25), Decimal(25)),
        None,
    )
    return replace(value, **changes)


def stopped():
    return subject._change(None, request(), now=NOW, writer_oid=42)


def arm_pair():
    row = stopped()
    clear = request(
        "clear_stop", expected_revision=row["revision"], approval_sha256="e" * 64
    )
    row = subject._change(row, clear, now=NOW + timedelta(seconds=1), writer_oid=42)
    arm = request(
        "arm",
        expected_revision=row["revision"],
        approval_sha256="e" * 64,
        arm_id="f" * 64,
        arm_expires_at=NOW + timedelta(seconds=25),
    )
    return subject._change(row, arm, now=NOW + timedelta(seconds=2), writer_oid=42), arm


def test_prepare_is_stopped_and_clear_is_a_distinct_operation():
    row = stopped()
    assert row["armed"] is False and row["emergency_stop"] is True
    with pytest.raises(subject.LiveOperatorControlError):
        subject._change(
            row,
            request(
                "arm",
                expected_revision=1,
                approval_sha256="e" * 64,
                arm_id="f" * 64,
                arm_expires_at=NOW + timedelta(seconds=25),
            ),
            now=NOW + timedelta(seconds=1),
            writer_oid=42,
        )
    assert row == stopped()


def test_refresh_changes_only_source_revision_counter_and_update_without_extending_arm():
    row, arm = arm_pair()
    refresh = replace(
        arm,
        action="refresh",
        expected_revision=row["revision"],
        source_revision_sha256="1" * 64,
    )
    after = subject._change(row, refresh, now=NOW + timedelta(seconds=3), writer_oid=42)
    assert {name for name in row if row[name] != after[name]} == {
        "source_revision_sha256",
        "revision",
        "updated_at",
    }
    assert (
        after["arm_id"] == row["arm_id"]
        and after["arm_expires_at"] == row["arm_expires_at"]
    )


@pytest.mark.parametrize(
    "change",
    [
        {"arm_expires_at": NOW + timedelta(seconds=26)},
        {"arm_id": "1" * 64},
        {"credential_session_sha256": "1" * 64},
        {"process_sha256": "1" * 64},
        {"policy_sha256": "1" * 64},
        {"expected_revision": 1},
        {"lease_until": NOW + timedelta(seconds=181)},
        {"approval_sha256": None},
        {"caps": (Decimal("0.25"), Decimal("0.25"), Decimal(25), Decimal(26))},
    ],
)
def test_refresh_refuses_scope_process_session_expiry_and_caps_drift(change):
    row, arm = arm_pair()
    refresh = replace(arm, action="refresh", expected_revision=row["revision"])
    with pytest.raises(subject.LiveOperatorControlError):
        subject._change(
            row,
            replace(refresh, **change),
            now=NOW + timedelta(seconds=3),
            writer_oid=42,
        )


def test_stop_is_negative_and_preserves_every_other_account_field():
    row, arm = arm_pair()
    stop = replace(
        arm, action="stop", expected_revision=row["revision"], approval_sha256=None
    )
    after = subject._change(row, stop, now=NOW + timedelta(minutes=1), writer_oid=42)
    assert after["armed"] is False and after["emergency_stop"] is True
    assert {name for name in row if row[name] != after[name]} == {
        "armed",
        "arm_id",
        "arm_expires_at",
        "emergency_stop",
        "revision",
        "updated_at",
    }


def _readback(row):
    raw = subject._row_json(row)
    return subject.LiveOperatorControlReadbackV1(raw, sha(raw))


def _disarm_pair():
    before, arm = arm_pair()
    disarmed = before | {
        "revision": before["revision"] + 1,
        "armed": False,
        "arm_id": None,
        "arm_expires_at": None,
        "updated_at": NOW + timedelta(seconds=3),
    }
    stop = replace(
        arm,
        action="stop",
        expected_revision=disarmed["revision"],
        pre_disarm_control=_readback(before),
    )
    return before, disarmed, stop


def test_stop_accepts_only_a_bound_exact_disarm_successor():
    before, disarmed, stop = _disarm_pair()
    with pytest.raises(subject.LiveOperatorControlError):
        subject._change(
            disarmed,
            replace(
                stop, expected_revision=before["revision"], pre_disarm_control=None
            ),
            now=NOW + timedelta(seconds=4),
            writer_oid=42,
        )
    stopped = subject._change(
        disarmed, stop, now=NOW + timedelta(seconds=4), writer_oid=42
    )
    assert stopped == disarmed | {
        "emergency_stop": True,
        "revision": before["revision"] + 2,
        "updated_at": NOW + timedelta(seconds=4),
    }


@pytest.mark.parametrize(
    "change",
    [
        {"revision": 5},
        {"armed": True},
        {"emergency_stop": True},
        {"arm_id": "1" * 64},
        {"process_sha256": "1" * 64},
        {"policy_sha256": "1" * 64},
        {"credential_session_sha256": "1" * 64},
        {"source_revision_sha256": "1" * 64},
        {"lease_until": NOW + timedelta(seconds=181)},
        {"margin_cap": Decimal(24)},
        {"updated_at": NOW},
    ],
)
def test_stop_disarm_handoff_refuses_nonexact_locked_row(change):
    _, disarmed, stop = _disarm_pair()
    with pytest.raises(subject.LiveOperatorControlError):
        subject._change(
            disarmed | change, stop, now=NOW + timedelta(seconds=4), writer_oid=42
        )


def test_stop_disarm_handoff_cannot_start_positive_control_or_adopt_tampered_pin():
    _, disarmed, stop = _disarm_pair()
    for request in (
        replace(stop, action="prepare"),
        replace(
            stop,
            pre_disarm_control=replace(stop.pre_disarm_control, row_sha256="0" * 64),
        ),
    ):
        with pytest.raises(subject.LiveOperatorControlError):
            subject._change(
                disarmed, request, now=NOW + timedelta(seconds=4), writer_oid=42
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("settled", [False, True])
async def test_coordinator_stop_retains_original_intent_and_uses_only_owned_disarm(
    monkeypatch, settled
):
    before, disarmed, stop = _disarm_pair()
    original_intent = intent().model_copy(
        update={
            name: before[name]
            for name in (
                "account_uid",
                "main_uid",
                "process_sha256",
                "credential_session_sha256",
                "source_revision_sha256",
                "policy_sha256",
                "arm_id",
            )
        }
        | {"expected_control_revision": before["revision"]}
    )
    session = object.__new__(qualification.OwnedLiveOperatorSessionV1)
    owner = object.__new__(qualification.OwnedLiveQualificationV1)
    readback = {"reservation_id": "2" * 64, "state": "reserved"}
    facts = qualification.LiveQualifiedExecutionFactsV1(
        intent_data=original_intent,
        intent_readback=canonical(readback),
        reservation_id=readback["reservation_id"],
        request_json=b"{}",
        request_sha256="3" * 64,
        session_factory=object(),
        role_pins=object(),
        source_owner=stop.source_owner,
        public_owner=object(),
        deadline_utc=original_intent.deadline,
        expiry_monotonic_ns=1,
        credential_session_sha256=original_intent.credential_session_sha256,
        account_uid=original_intent.account_uid,
        main_uid=original_intent.main_uid,
        arm_id=original_intent.arm_id,
    )
    handle = physical._PhysicalLiveWriteGateV1(key=physical._GATE_KEY)
    statement = next(
        sql
        for sql in ledger_schema.UPGRADE_SQL
        if sql.startswith("CREATE FUNCTION public.native_live_disarm_v1(")
    )
    record = {
        "owner": owner,
        "facts": facts,
        "consumed": True,
        "gate": ref(handle),
        "pid": physical.os.getpid(),
        "thread": physical.threading.get_ident(),
        "task": asyncio.current_task(),
        "loop": asyncio.get_running_loop(),
        "session": SimpleNamespace(in_transaction=lambda: False),
        "phase": "spent",
        "response_checked": True,
        "attempted": True,
        "accepted": 2,
        "wire": b"{}",
        "negative_control_pending": False,
        "settled_disarm_successor": {
            "schema": "ctcc.native_live.exact_disarm_successor_data.v1",
            "before": tuple(
                before[name]
                for name in (
                    "account_uid",
                    "main_uid",
                    "process_sha256",
                    "credential_session_sha256",
                    "policy_sha256",
                    "revision",
                    "armed",
                    "arm_id",
                    "emergency_stop",
                )
            ),
            "after_revision": disarmed["revision"],
            "source_statement_sha256": sha(statement.encode("utf8")),
        }
        if settled
        else None,
    }
    monkeypatch.setitem(physical._GATES, handle, record)
    monkeypatch.setitem(
        qualification._QUALIFIED,
        owner,
        {"session": session, "facts": facts, "spent": True},
    )
    state = {
        "active": False,
        "runtime": object(),
        "physical_handle": handle,
        "qualified_owner": owner,
        "entry_native_intent": original_intent,
        "entry_native_readback": readback,
        "control": before,
        "control_readback": stop.pre_disarm_control,
        "source_owner": facts.source_owner,
        "policy_sha256": before["policy_sha256"],
        "process_sha256": before["process_sha256"],
        "arm_id": before["arm_id"],
        "deadline": stop.arm_expires_at,
        "lease_until": stop.lease_until,
        "caps": stop.caps,
        "approval_sha256": stop.approval_sha256,
        "identity": {
            "uid": before["account_uid"],
            "main_uid": before["main_uid"],
            "credential_session_sha256": before["credential_session_sha256"],
            "source_revision_sha256": before["source_revision_sha256"],
        },
    }

    async def foreign_task():
        with pytest.raises(physical.NativeLiveWriteError):
            qualification._stop_disarm_successor(session, state)

    await asyncio.create_task(foreign_task())
    with pytest.raises(physical.NativeLiveWriteError):
        physical._owned_live_stop_disarm_revision_v1(
            handle, object(), facts, key=physical._OPERATOR_STOP_SUCCESSOR_KEY_V1
        )

    if settled:
        with monkeypatch.context() as changed:
            changed.setitem(readback, "reservation_id", "4" * 64)
            with pytest.raises(qualification.OwnedLiveQualificationError):
                qualification._stop_disarm_successor(session, state)
        with monkeypatch.context() as changed:
            changed.setitem(
                record["settled_disarm_successor"], "source_statement_sha256", "0" * 64
            )
            with pytest.raises(physical.NativeLiveWriteError):
                qualification._stop_disarm_successor(session, state)

    locked_row = disarmed if settled else before

    class InertRepository:
        async def apply_owned_request_v1(self, request):
            assert state["control"] is before
            actual = qualification._consume_owned_live_operator_request_v1(
                request, key=subject._SOURCE_KEY_V1
            )
            assert actual.expected_revision == locked_row["revision"]
            assert actual.pre_disarm_control is (
                stop.pre_disarm_control if settled else None
            )
            return _readback(
                subject._change(
                    locked_row, actual, now=NOW + timedelta(seconds=4), writer_oid=42
                )
            )

    monkeypatch.setattr(qualification, "_session", lambda *_args, **_kw: state)
    monkeypatch.setattr(
        qualification.runtime,
        "_replay_live_runtime_v1",
        lambda *_args, **_kw: {"operator_factory": None, "operator_pins": None},
    )
    monkeypatch.setattr(
        subject,
        "NativeLiveOperatorControlRepositoryV1",
        lambda *_args: InertRepository(),
    )

    after = await qualification._control(session, "stop")
    assert after["revision"] == locked_row["revision"] + 1
    assert after["emergency_stop"] is True
    assert original_intent.expected_control_revision == before["revision"]
    assert facts.intent_data is state["entry_native_intent"] is original_intent


def test_prepare_cannot_relax_saved_caps_or_restore_an_arm():
    row = stopped()
    lower = replace(
        request(),
        expected_revision=1,
        caps=(Decimal("0.1"), Decimal("0.1"), Decimal(10), Decimal(10)),
    )
    after = subject._change(row, lower, now=NOW + timedelta(seconds=1), writer_oid=42)
    restore = replace(request(), expected_revision=after["revision"])
    again = subject._change(
        after, restore, now=NOW + timedelta(seconds=2), writer_oid=42
    )
    assert (
        tuple(
            again[k]
            for k in (
                "per_trade_risk_cap",
                "portfolio_risk_cap",
                "margin_cap",
                "micro_notional_cap",
            )
        )
        == lower.caps
    )
    armed, _arm = arm_pair()
    with pytest.raises(subject.LiveOperatorControlError):
        subject._change(
            armed,
            replace(request(), expected_revision=armed["revision"]),
            now=NOW + timedelta(seconds=3),
            writer_oid=42,
        )


@pytest.mark.parametrize(
    "expiry", [None, NOW, NOW + timedelta(seconds=40), NOW.replace(tzinfo=None)]
)
def test_arm_expiry_unknown_expired_extended_or_naive_is_refused(expiry):
    row = stopped()
    clear = request("clear_stop", expected_revision=1, approval_sha256="e" * 64)
    row = subject._change(row, clear, now=NOW, writer_oid=42)
    arm = request(
        "arm",
        expected_revision=2,
        approval_sha256="e" * 64,
        arm_id="f" * 64,
        arm_expires_at=expiry,
    )
    with pytest.raises(subject.LiveOperatorControlError):
        subject._change(row, arm, now=NOW + timedelta(seconds=1), writer_oid=42)


def test_operator_has_exact_fifteen_grants_and_no_ledger_financial_write_or_execute():
    statements = spec.live_operator_control_grant_sql_v1("ctcc_live_operator")
    assert len(statements) == 15
    assert len(spec.READ_TABLES) == 12
    assert sum("GRANT INSERT" in sql for sql in statements) == 1
    assert sum("GRANT UPDATE" in sql for sql in statements) == 1
    assert all(
        "EXECUTE" not in sql and "DELETE" not in sql and "TRUNCATE" not in sql
        for sql in statements
    )
    assert all(
        "native_live_controls_v1" in sql
        for sql in statements
        if "INSERT" in sql or "UPDATE" in sql
    )
    for invalid in ("public", "role;GRANT ALL", '"bad"', "", True):
        with pytest.raises(ValueError):
            spec.live_operator_control_grant_sql_v1(invalid)


def test_unconfigured_operator_factory_and_owner_role_are_refused_before_io():
    with pytest.raises(
        (subject.LiveOperatorControlError, subject.ledger.LiveLedgerDataError)
    ):
        subject.NativeLiveOperatorControlRepositoryV1(
            object(), subject.LiveOperatorRolePinsV1(1, 2, 3, "operator", 2)
        )
