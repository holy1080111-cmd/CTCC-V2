"""Cold configuration proof and commit sequencing with synthetic SQL observations."""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from app.database.repositories import native_leverage_configuration_cold_0061_v1 as cold
from app.domain.source_primitives import canonical, decode, sha
from app.trade_qualification import demo_control as control
from app.trade_qualification.reservations import LedgerScope


@pytest.fixture
def prepared():
    now = datetime(2026, 12, 3, 7, tzinfo=UTC)
    account_id = "7000061"
    items = ["demo", account_id, "USDT"]
    scope = dict(
        zip(("environment", "account_id", "settlement_currency"), items, strict=True)
    )
    original = control.acquire(
        None,
        scope=control.ControlScope("demo", account_id),
        owner_sha256="1" * 64,
        pins=control.ControlPins("2" * 64, "3" * 64, "4" * 64),
        now=now - timedelta(seconds=60),
    )
    stopped = replace(
        original,
        revision=2,
        emergency_stop=True,
        updated_at=now - timedelta(seconds=15),
        lease_until=now - timedelta(seconds=15),
    )
    request = canonical(
        {"instId": "BTC-USDT-SWAP", "lever": "5", "mgnMode": "isolated"}
    )
    plan = canonical(
        {
            "schema_version": "ctcc.native_flat_leverage_configuration.plan.v1",
            "action": "SET_LEVERAGE",
            "position_mode": "net_mode",
            "configured_leverage": 3,
            "target_leverage": 5,
            "request_sha256": sha(request),
        }
    )
    source = canonical(
        {
            "schema_version": "ctcc.native_flat_leverage_source.v1",
            "scope": items,
            "configuration_plan_sha256": sha(plan),
            "execution_authority": False,
            "order_retry_authority": False,
            "account_complete": False,
            "account_revision_issued": False,
        }
    )
    core_fields = {
        "account_revision": 0,
        "previous_ledger_revision": 0,
        "ledger_revision": 1,
        "claims_sha256": None,
        "control_revision": original.revision,
        "control_event_sha256": "5" * 64,
        "source_sha256": sha(source),
        "plan_sha256": sha(plan),
        "request_sha256": sha(request),
        "original_expires_at": (now - timedelta(seconds=31)).isoformat(),
    }
    core = canonical(
        {
            **core_fields,
            "schema_version": "ctcc.native_leverage_configuration.intent.v1",
            "scope": items,
            "execution_authority": False,
            "order_retry_authority": False,
            "owner_sha256": original.owner_sha256,
            "owner_epoch": original.owner_epoch,
        }
    )
    return cold._LockedConfiguration(
        {
            **scope,
            "account_revision": 0,
            "ledger_revision": 1,
            "claims_json": None,
            "claims_sha256": None,
            "updated_at": (now - timedelta(seconds=50)).isoformat(),
        },
        {
            **scope,
            **core_fields,
            "phase": "prepared",
            "latest_result_sequence": 0,
            "core_json": core.decode("ascii"),
            "intent_id": sha(core),
            "source_json": source.decode("ascii"),
            "request_json": request.decode("ascii"),
            "plan_json": plan.decode("ascii"),
            "db_role_oid": 501,
            "db_backend_pid": 110,
            "db_transaction_id": "101",
            "db_recorded_at": (now - timedelta(seconds=50)).isoformat(),
        },
        (),
        (),
        stopped,
        "6" * 64,
        2,
        ("writer", "writer", "none", 501, False, False, False, 120, "102", now),
    )


def _committed(before):
    raw = cold._prepared(before)
    intent = before.intent
    written_at = before.writer[9] + timedelta(microseconds=1)
    scope = {**before.scope, "ledger_revision": 2, "updated_at": written_at.isoformat()}
    event = {
        key: intent[key]
        for key in (
            "environment",
            "account_id",
            "settlement_currency",
            "account_revision",
            "db_role_oid",
            "intent_id",
        )
    }
    event.update(
        result_id=sha(raw),
        attempt_id=None,
        previous_phase="prepared",
        phase="not_sent",
        result_sequence=1,
        previous_ledger_revision=1,
        ledger_revision=2,
        result_json=raw.decode("ascii"),
        db_transaction_id=before.writer[8],
        db_backend_pid=before.writer[7],
        db_recorded_at=written_at.isoformat(),
    )
    return replace(
        before,
        scope=scope,
        intent={**intent, "phase": "not_sent", "latest_result_sequence": 1},
        results=(event,),
        writer=(*before.writer[:9], written_at),
    )


def test_cold_transition_binds_original_and_current_control(prepared):
    body = decode(cold._prepared(prepared))
    assert tuple(sorted(body)) == cold.schema.COLD_RESULT_KEYS
    assert body["classification"] == "not_sent" and body["attempt_id"] is None
    assert body["current_control_event_sha256"] == prepared.event
    assert body["current_control_state_sha256"] == cold._state_sha(prepared.state)
    assert (
        body["original_control_event_sha256"] == prepared.intent["control_event_sha256"]
    )
    assert body["source_sha256"] == prepared.intent["source_sha256"]
    assert body["plan_sha256"] == prepared.intent["plan_sha256"]
    assert body["execution_authority"] is body["order_retry_authority"] is False


def test_later_negative_stop_reopens_the_exact_terminal_evidence(prepared):
    def row(state, action, previous):
        raw = control.canonical(
            {
                "version": "ctcc.demo_control_event.v1",
                "command_id": "7" * 64,
                "action": action,
                "previous_sha256": previous,
                "state": control.document(state),
            }
        )
        return (
            state.revision,
            action,
            previous,
            control.digest(raw),
            cold._state_sha(state),
            raw,
        )

    first = row(prepared.state, "estop", prepared.intent["control_event_sha256"])
    prepared = replace(prepared, event=first[3])
    after = _committed(prepared)
    later_at = after.writer[9] + timedelta(seconds=1)
    later = replace(
        prepared.state, revision=3, updated_at=later_at, lease_until=later_at
    )
    second = row(later, "disarm", first[3])
    historical = cold._negative_stop_suffix((first, second), later, second[3], 2)
    assert historical == (prepared.state, first[3])
    observed = replace(
        after,
        state=later,
        event=second[3],
        historical_stop=historical,
        writer=(*after.writer[:8], "103", later_at + timedelta(seconds=1)),
    )
    assert cold._terminal(observed)[0] == after.results[0]
    forbidden = row(later, "clear_stop", first[3])
    with pytest.raises(cold.NativeLeverageColdConfigurationRefused):
        cold._negative_stop_suffix((first, forbidden), later, forbidden[3], 2)
    new_owner = replace(later, owner_sha256="9" * 64)
    reowned = row(new_owner, "disarm", first[3])
    with pytest.raises(cold.NativeLeverageColdConfigurationRefused):
        cold._negative_stop_suffix((first, reowned), new_owner, reowned[3], 2)


@pytest.mark.parametrize(
    "failure", ("attempt", "phase", "lease", "stop", "revision", "source", "role")
)
def test_cold_transition_refuses_every_inconsistent_prepared_binding(prepared, failure):
    candidate = {
        "attempt": replace(prepared, attempts=("attempt",)),
        "phase": replace(prepared, intent={**prepared.intent, "phase": "unknown"}),
        "lease": replace(
            prepared, state=replace(prepared.state, lease_until=prepared.writer[9])
        ),
        "stop": replace(prepared, state=replace(prepared.state, emergency_stop=False)),
        "revision": replace(prepared, scope={**prepared.scope, "ledger_revision": 2}),
        "source": replace(
            prepared, intent={**prepared.intent, "source_sha256": "0" * 64}
        ),
        "role": replace(
            prepared, writer=(*prepared.writer[:3], 400, *prepared.writer[4:])
        ),
    }[failure]
    with pytest.raises(ValueError):
        cold._prepared(candidate)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault", (None, "unknown_commit", "changed_readback", "same_xid", "observe")
)
async def test_cold_commit_readback_and_uncertain_never_retry(
    monkeypatch, prepared, fault
):
    """Simulate driver boundaries only. This test opens no database."""
    after = _committed(prepared)
    read = replace(
        after,
        writer=(
            *after.writer[:7],
            130,
            "103",
            after.writer[9] + timedelta(microseconds=1),
        ),
    )
    if fault == "changed_readback":
        read = replace(read, shared_revision=read.shared_revision + 1)
    if fault == "same_xid":
        read = replace(read, writer=(*read.writer[:8], after.writer[8], read.writer[9]))
    snapshots = iter((read,) if fault == "observe" else (prepared, after, read))
    events = []
    session_number = 0

    class Session:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            events.append(("closed", self.number))

        def begin(self):
            return Transaction(self.number)

    class Transaction:
        def __init__(self, number):
            self.number = number

        def __await__(self):
            async def opened():
                return self

            return opened().__await__()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            return None

        async def commit(self):
            events.append(("commit", self.number))
            if fault == "unknown_commit":
                raise ConnectionError("synthetic commit reply missing")

    def factory():
        nonlocal session_number
        session_number += 1
        instance = Session()
        instance.number = session_number
        return instance

    @asynccontextmanager
    async def holder(_selected, _roles, session, _scope, _profile):
        events.append(("held", session.number))
        yield object()

    async def snapshot(_selected, session, _scope, _intent, _held):
        events.append(("snapshot", session.number))
        return next(snapshots)

    async def record(session, _scope, intent, before, raw):
        assert before is prepared and intent == prepared.intent["intent_id"]
        assert raw == cold._prepared(prepared)
        events.append(("insert", session.number))

    monkeypatch.setattr(cold, "_validate_selection", lambda *_: object())
    monkeypatch.setattr(cold, "_hold", holder)
    monkeypatch.setattr(cold, "_snapshot", snapshot)
    monkeypatch.setattr(cold, "_write_result", record)
    selected = SimpleNamespace(writer_factory=factory)
    scope = LedgerScope(
        account_id=prepared.intent["account_id"], settlement_currency="USDT"
    )
    args = selected, object(), scope, prepared.intent["intent_id"]
    if fault == "observe":
        outcome = await cold.observe_expired_prepared_leverage_configuration_0061_v1(
            *args
        )
        assert outcome.result_id == after.results[0]["result_id"]
        assert events == [("held", 1), ("snapshot", 1), ("closed", 1)]
        return
    if fault is None:
        outcome = await cold.reconcile_expired_prepared_leverage_configuration_0061_v1(
            *args
        )
        assert outcome.result_id == after.results[0]["result_id"]
        assert (
            outcome.account_complete
            is outcome.execution_authority
            is outcome.order_retry_authority
            is False
        )
    else:
        with pytest.raises(
            cold.NativeLeverageColdConfigurationUncertain, match="readback_required"
        ):
            await cold.reconcile_expired_prepared_leverage_configuration_0061_v1(*args)
    assert events == [
        ("held", 1),
        ("snapshot", 1),
        ("insert", 1),
        ("snapshot", 1),
        ("commit", 1),
        ("closed", 1),
        *(
            (("held", 2), ("snapshot", 2), ("closed", 2))
            if fault != "unknown_commit"
            else ()
        ),
    ]
