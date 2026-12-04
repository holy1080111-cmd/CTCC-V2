"""Source/DTO/capability negatives; no database, exchange key or Arm."""

import copy
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from app.database.repositories import native_live_financial_epoch_v1 as subject
from app.domain.source_primitives import canonical, sha


@pytest.mark.asyncio
async def test_unconfigured_factory_or_role_dto_fails_before_source_or_database(
    monkeypatch,
):
    monkeypatch.setattr(
        subject.rows_source,
        "read_owned_live_financial_rows_data_v1",
        lambda *a: pytest.fail("source accessed"),
    )
    with pytest.raises(subject.LiveFinancialEpochError):
        await subject.observe_owned_live_financial_epoch_v1(
            {"complete": True, "seed": 0}, factory=object(), role_pins=object()
        )


@pytest.mark.asyncio
async def test_constructor_key_saved_facts_or_copied_receipt_cannot_mint_financial_owner():
    with pytest.raises(subject.LiveFinancialEpochError):
        subject.OwnedLiveFinancialEpochV1(key=object())
    forged = subject.OwnedLiveFinancialEpochV1(key=subject._KEY)
    with pytest.raises(subject.LiveFinancialEpochError):
        subject._replay_owned_live_financial_epoch_v1(forged, key=subject._KEY)
    with pytest.raises(subject.LiveFinancialEpochError):
        copy.copy(forged)
    with pytest.raises(subject.LiveFinancialEpochError):
        subject._replay_owned_live_financial_epoch_v1(
            {"passed": True}, key=subject._KEY
        )


def test_constraint_plan_normalization_preserves_actual_predicate_differences():
    expected = [
        {"Plan": {"Node Type": "Seq Scan", "Filter": "equity > 0", "Total Cost": 100}}
    ]
    same = [
        {"Plan": {"Node Type": "Seq Scan", "Filter": "equity > 0", "Total Cost": 200}}
    ]
    drift = [
        {"Plan": {"Node Type": "Seq Scan", "Filter": "equity >= 0", "Total Cost": 100}}
    ]
    assert subject._plan_shape(expected) == subject._plan_shape(same)
    assert subject._plan_shape(expected) != subject._plan_shape(drift)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario",
    ("fresh", "absent", "empty", "forged", "tip_changed", "source_expired", "locked"),
)
async def test_inspection_reads_exact_current_epoch_without_issuing_writes(
    monkeypatch, scenario
):
    source_owner, pins, epoch, first = object(), object(), b"epoch", b"sample"
    if scenario == "absent":
        persisted = None, ()
        tip = None
    elif scenario == "empty":
        persisted = epoch, ()
        tip = sha(epoch), None, None
    else:
        persisted = epoch, (first,)
        tip = (sha(epoch), 1, sha(first))
        if scenario == "tip_changed":
            tip = (sha(epoch), 2, sha(b"concurrent-sample"))
    rows = SimpleNamespace(
        account_uid="101",
        main_uid="102",
        credential_session_sha256="a" * 64,
        source_revision_sha256="b" * 64,
    )
    calls = []

    class ReadSession:
        @asynccontextmanager
        async def begin(self):
            calls.append("begin")
            yield transaction

        async def execute(self, statement, *_):
            statement = str(statement)
            if statement.startswith("SET "):
                calls.append(statement)
                return None
            assert statement.startswith("SELECT e.epoch_sha256,p.sequence")
            calls.append("tip")
            return SimpleNamespace(one_or_none=lambda: tip)

        async def scalar(self, statement, *_):
            assert str(statement) == "SELECT pg_try_advisory_xact_lock(:key)"
            calls.append("lock")
            return scenario != "locked"

    transaction, session = object(), ReadSession()

    @asynccontextmanager
    async def factory():
        yield session

    async def profile(observed_session, observed_pins):
        assert observed_session is session and observed_pins is pins
        calls.append("profile")

    async def prefix(observed_session, identity):
        assert observed_session is session and identity == "epoch_id"
        calls.append("prefix")
        return persisted

    def verify(owner, *, key):
        assert owner is source_owner and key is subject._SEAL_KEY
        assert subject._SEAL_ACTIVE.get() is session
        scope = subject._SEAL_HELD[session]
        assert scope["verify_only"] is True
        assert scope["transaction"] is transaction
        assert (scope["epoch"], scope["prefix"]) == persisted
        calls.append("verify")
        if scenario == "forged":
            raise ValueError("private receipt details")

    def replay_math(actual_rows, *, original_epoch_json, original_prefix):
        assert actual_rows is rows
        assert (original_epoch_json, original_prefix) == persisted
        calls.append("math")

    def replay_source(owner, *, key):
        assert owner is source_owner and key is subject.source._SOURCE_KEY
        assert subject._SEAL_ACTIVE.get() is None
        assert session not in subject._SEAL_HELD
        calls.append("source")
        if scenario == "source_expired":
            raise ValueError("private source details")
        return {
            "uid": rows.account_uid,
            "main_uid": rows.main_uid,
            "credential_session_sha256": rows.credential_session_sha256,
            "source_revision_sha256": rows.source_revision_sha256,
        }

    monkeypatch.setattr(subject, "_factory", lambda *_: None)
    monkeypatch.setattr(subject, "_profile", profile)
    monkeypatch.setattr(subject, "_prefix", prefix)
    monkeypatch.setattr(subject.authentication, "verify_original_prefix_v1", verify)
    for signing in ("issue_original_genesis_v1", "issue_original_sample_v1"):
        monkeypatch.setattr(
            subject.authentication, signing, lambda *_a, **_kw: pytest.fail("signing")
        )
    monkeypatch.setattr(subject.math, "sample_document", replay_math)
    monkeypatch.setattr(
        subject.math, "epoch_document", lambda _: canonical({"epoch_id": "epoch_id"})
    )
    monkeypatch.setattr(
        subject.rows_source, "read_owned_live_financial_rows_data_v1", lambda _: rows
    )
    monkeypatch.setattr(subject.source, "_replay_owned_live_source_v1", replay_source)
    if scenario in ("fresh", "absent"):
        value = await subject.inspect_owned_live_financial_window_v1(
            source_owner, factory=factory, role_pins=pins
        )
        assert value is (None if scenario == "absent" else True)
    else:
        with pytest.raises(
            subject.LiveFinancialEpochError,
            match=r"^native_live_financial_window_refused$",
        ):
            await subject.inspect_owned_live_financial_window_v1(
                source_owner, factory=factory, role_pins=pins
            )
    assert session not in subject._SEAL_HELD
    assert subject._SEAL_ACTIVE.get() is None
    assert [calls[i + 1] for i, call in enumerate(calls) if call == "begin"] == [
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"
    ] * calls.count("begin")
    assert ("verify" in calls) == (scenario not in ("absent", "empty", "locked"))
    assert ("math" in calls) == (scenario in ("fresh", "tip_changed", "source_expired"))
    assert ("source" in calls) == (scenario in ("fresh", "absent", "source_expired"))
