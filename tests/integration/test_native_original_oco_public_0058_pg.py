"""Actual public0058/TLS protective closure and restart journal mechanics.

Raw venue/qualification ingress is DECLARED SYNTHETIC. No native source owner,
runtime Arm, API, order or real-account acceptance is created. Every actual
public migration, role, source/issuer/intent/journal/closure trigger stays on.
"""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.repositories import native_postsubmit_v1 as postsubmit
from app.database.repositories import native_protective_hold_v1 as protected
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_hold_schema_v58 as hold_schema
from app.domain.source_primitives import decode, sha
from app.trade_qualification import native_postsubmit_reconciliation_v1 as native
from app.trade_qualification import native_reconciliation_facts_v1 as facts
from tests.integration.native_public_protective_0058_fixture_v1 import (
    _sessions,
    declared_public_original_oco,
    prepare_public_reservation,
    prepare_public_source,
    wait_until,
)
from tests.integration.test_native_demo_profile_0058_pg import (
    _actual58_demo_lab as _actual58_demo_lab,  # noqa: PLC0414 -- exact isolated fixture registration.
)
from tests.unit import test_native_ledger_contracts_v2 as wire_fixture
from tests.unit import test_native_reconciliation_facts_v1 as target_fixture
from tests.unit.test_native_retrospective_oco_facts_v1 import (
    declared_retrospective_records,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def _template(request):
    direction, mode = getattr(request, "param", ("long", "net_mode"))
    declared = wire_fixture.synthetic.__wrapped__(
        SimpleNamespace(param=(direction, mode))
    )
    return target_fixture.target.__wrapped__(declared)


async def _guards(owner):
    async with owner.connect() as connection:
        return tuple(
            (
                await connection.execute(
                    text(
                        "SELECT c.relname,t.tgname,t.tgenabled::text,p.proname,pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p.prosrc,'UTF8')),'hex') FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid WHERE c.relnamespace='public'::regnamespace AND NOT t.tgisinternal ORDER BY c.relname,t.tgname"
                    )
                )
            ).all()
        )


@pytest.mark.parametrize(
    "_template",
    [
        ("long", "net_mode"),
        ("short", "net_mode"),
        ("long", "long_short_mode"),
        ("short", "long_short_mode"),
    ],
    indirect=True,
)
async def test_actual0058_public_original_oco_closure_and_new_postflat_journal_preserve_lineage(
    monkeypatch, _actual58_demo_lab, _template
):
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    assert roles.observation.database_head == "0058"
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    journal, _ = await prepare_public_reservation(
        selected, item, recorded, issued, source_plan, _template
    )
    original, current, hold = await journal.seed_hold(recorded)
    closed = await journal.close(original, current, hold)
    assert (
        await journal.replay_and_append_after_flat(original, current, closed)
        != closed.write_xid
    )
    await journal.journal_data_readback("reconciled_flat")
    assert await _guards(owner) == before
    assert (
        await observe_restricted_native_roles_0056_witness_v1(
            selected, source=ROOT, profile=profiles.DB0058
        )
    ) == roles


@pytest.mark.parametrize("restart", [False, True], ids=["owned_response", "restart"])
async def test_actual0058_normal_filled_data_and_hold_commit_together_and_replay(
    monkeypatch, _actual58_demo_lab, _template, restart
):
    """Production DB writer/trigger path, with only fictional Source ingress."""
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    operator_digest = sha(b"declared DB0058 protected-entry request")
    journal, _ = await prepare_public_reservation(
        selected,
        item,
        recorded,
        issued,
        source_plan,
        _template,
        protected_request_sha256=operator_digest,
        retain_uncertain=not restart,
    )
    original, _ = declared_public_original_oco(journal.target)
    original = _sessions(original, "normal58-original")
    await wait_until(original[-1][1].eof_at)
    assessment = facts.assess_native_reconciliation_v1(journal.target, original)
    assert assessment.filled_and_protected is True
    # The fixture supplies the already authenticated private Source boundary;
    # the real DB0058 selected transaction, target, append, SQL guards and
    # independent durable replay remain production code. This does not attest
    # that a venue, native Source owner or post-submit caller was exercised.
    binding = object()
    source = native.NativeReconciliationSourceContextV1(
        None,
        item.scope,
        selected.writer_factory,
        source_plan["origin"],
        recorded["control"].pins.credential_session_sha256,
        object(),
        None if restart else object(),
    )
    state = {
        "kind": "recovery" if restart else "current",
        "reservation_id": journal.target.reservation_id,
        "assessment": assessment,
        "durable_assessment": assessment,
        "durable_observations": original,
    }

    def fixture_source(actual):
        assert actual is binding
        return state, source

    def fixture_profile(actual):
        assert actual is binding
        return selected, roles

    async def fixture_scan(actual, raw):
        assert actual is binding and type(raw) is bytes and raw

    with monkeypatch.context() as fixture:
        fixture.setattr(postsubmit, "_source", fixture_source)
        fixture.setattr(postsubmit, "_database_profile", fixture_profile)
        fixture.setattr(postsubmit, "_scan", fixture_scan)
        try:
            async with postsubmit._transaction(binding) as parts:
                target = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                state["target"] = replace(target, facts=journal.target)
            purpose = target.intent.normal_protected_entry_purpose
            assert purpose.operator_request_sha256 == operator_digest
            assert purpose.reservation_id == journal.target.reservation_id
            if restart:
                assert (target.current_state, target.current_state_revision) == (
                    "consumed",
                    2,
                )
                assert await protected.read_owned_protected_history_v1(binding) is None
                assert (
                    await postsubmit.read_native_recovery_close_history_v1(binding)
                    is None
                )
                state["recovery_protected_entry_purpose"] = (
                    protected._read_recovery_protected_entry_purpose_v1(binding)
                )
                assert state["recovery_protected_entry_purpose"] == purpose
                await postsubmit.record_native_initial_v1(binding)
            else:
                state["protected_entry_caller"] = {
                    "frozen_native_plan": SimpleNamespace(
                        protected_request_sha256=operator_digest
                    )
                }
                state["response_source"] = SimpleNamespace(
                    transport_facts=SimpleNamespace(
                        request_json=target.request_json,
                        intent=target.intent,
                        consumed=target.consumed,
                    )
                )
                async with selected.writer_factory() as session, session.begin():
                    await journal.append(
                        session,
                        {"version": "ctcc.declared_public58_initial.v1"},
                        kind="initial",
                    )
            async with selected.writer_factory() as session, session.begin():
                manifest, _ = await journal.manifest(
                    session, original, assessment, label="normal58-original"
                )
            state["durable_readback_manifest_id"] = manifest
            result = await postsubmit.finish_native_reconciliation_v1(binding)
            assert result.risk_hold_retained is True
            assert result.execution_authority is result.order_retry_authority is False
            held_id = state["normal_hold_committed"][0]
            async with selected.writer_factory() as session, session.begin():
                rows = (
                    await session.execute(
                        text(
                            "SELECT sequence,outcome_id,previous_sha256,"
                            "capture_json::jsonb->>'version' AS version,xmin::text "
                            "FROM public.qualification_submission_outcomes "
                            "WHERE reservation_id=:rid ORDER BY sequence"
                        ),
                        {"rid": journal.target.reservation_id},
                    )
                ).all()
                status = (
                    await session.execute(
                        text(
                            "SELECT state,state_revision FROM public.qualification_reservations "
                            "WHERE reservation_id=:rid"
                        ),
                        {"rid": journal.target.reservation_id},
                    )
                ).one()
                spool_count = await session.scalar(
                    text(
                        "SELECT count(*) FROM public.qualification_report_spool "
                        "WHERE reservation_id=:rid"
                    ),
                    {"rid": journal.target.reservation_id},
                )
                reader_xid = await session.scalar(
                    text("SELECT pg_current_xact_id()::text")
                )
            generic, holding = rows[-2:]
            assert (generic.version, holding.version) == (
                "ctcc.native_verified_reconciliation_data.v1",
                hold_schema.HOLD_VERSION,
            )
            assert generic.sequence + 1 == holding.sequence
            assert generic.outcome_id == result.outcome_id
            assert holding.outcome_id == held_id
            assert holding.previous_sha256 == generic.outcome_id
            assert generic.xmin == holding.xmin
            assert generic.xmin != str(int(reader_xid) % (2**32))
            assert tuple(status) == ("uncertain", 3)
            assert ("owned_filled_result" in state) is not restart
            assert spool_count == 0
            assert not any(
                row.version
                in (
                    "ctcc.native_controlled_close_intent.v1",
                    hold_schema.TERMINAL_VERSION,
                )
                for row in rows
            )
            replay = await protected.read_owned_protected_history_v1(binding)
            assert replay.hold_outcome_id == held_id
            assert replay.original_assessment_sha256 == sha(assessment.receipt_json)
            assert replay.read_metadata[8] != reader_xid
            assert await _guards(owner) == before
        finally:
            postsubmit._RECOVERY_HISTORY_BUFFERS_V1.pop(binding, None)


async def test_actual0058_retrospective_oco_data_keeps_reservation_held(
    monkeypatch, _actual58_demo_lab, _template
):
    """Actual restricted transaction and raw readback with declared venue pages."""
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    journal, _ = await prepare_public_reservation(
        selected,
        item,
        recorded,
        issued,
        source_plan,
        _template,
        protected_request_sha256=sha(b"declared retrospective normal entry"),
        retain_uncertain=False,
    )
    observations = declared_retrospective_records(journal.target)
    await wait_until(observations[-1][1].eof_at)
    binding = object()
    source = native.NativeReconciliationSourceContextV1(
        None,
        item.scope,
        selected.writer_factory,
        source_plan["origin"],
        sha(b"declared fresh retrospective credential session"),
        object(),
        None,
    )
    state = {
        "kind": "recovery",
        "reservation_id": journal.target.reservation_id,
        "observations": list(observations),
    }

    def fixture_source(actual):
        assert actual is binding
        return state, source

    def fixture_profile(actual):
        assert actual is binding
        return selected, roles

    async def fixture_scan(actual, raw):
        assert actual is binding and type(raw) is bytes and raw

    with monkeypatch.context() as fixture:
        fixture.setattr(postsubmit, "_source", fixture_source)
        fixture.setattr(postsubmit, "_database_profile", fixture_profile)
        fixture.setattr(postsubmit, "_scan", fixture_scan)
        try:
            async with postsubmit._transaction(binding) as parts:
                target = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                assert (target.current_state, target.current_state_revision) == (
                    "consumed",
                    2,
                )
                state["target"] = replace(target, facts=journal.target)
            assert await protected.read_owned_protected_history_v1(binding) is None
            assert (
                await postsubmit.read_native_recovery_close_history_v1(binding) is None
            )
            state["recovery_protected_entry_purpose"] = (
                protected._read_recovery_protected_entry_purpose_v1(binding)
            )
            await postsubmit.record_native_initial_v1(binding)
            await postsubmit.retain_native_readback_v1(binding)
            result = await postsubmit.record_native_retrospective_oco_data_v1(binding)
            assert (
                result.classification
                == "retrospective_original_oco_terminal_evidence_retained"
            )
            assert result.risk_hold_retained is True
            assert result.execution_authority is result.order_retry_authority is False
            replay = state["verified_retrospective_oco_recovery"]
            assert replay[0] is result and replay[2] == observations
            assessment = decode(replay[1].receipt_json)
            assert assessment["prior_active_protection_state"] is None
            assert assessment["release_authority"] is False
            async with postsubmit._transaction(binding) as parts:
                rows = await postsubmit._outcomes(parts[3], state["target"])
                assert parts[-1][8] != replay[3][8]
                documents = [decode(row.capture_json.encode(), 140000) for row in rows]
                versions = [doc["version"] for doc in documents]
                assert hold_schema.HOLD_VERSION not in versions
                assert hold_schema.TERMINAL_VERSION not in versions
                assert "ctcc.native_controlled_close_intent.v1" not in versions
                assert (
                    versions.count(
                        "ctcc.native_retrospective_oco_terminal_journal_data.v1"
                    )
                    == 1
                )
                assert rows[-1].outcome_id == result.outcome_id
                assert documents[-1]["risk_hold_retained"] is True
                current = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                assert (current.current_state, current.current_state_revision) == (
                    "uncertain",
                    3,
                )
            assert await _guards(owner) == before
        finally:
            postsubmit._RECOVERY_HISTORY_BUFFERS_V1.pop(binding, None)


@pytest.mark.parametrize(
    "mutation", ["changed_protection", "partial_fill", "ambiguous_child"]
)
async def test_actual0058_public_changed_or_incomplete_oco_remains_durably_held(
    monkeypatch, _actual58_demo_lab, _template, mutation
):
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    journal, _ = await prepare_public_reservation(
        selected, item, recorded, issued, source_plan, _template
    )
    original, current, hold = await journal.seed_hold(recorded)
    rejected = await journal.close(original, current, hold, mutation=mutation)
    assert await journal.readback_held() != rejected.write_xid
    await journal.journal_data_readback("uncertain")
    assert await _guards(owner) == before
