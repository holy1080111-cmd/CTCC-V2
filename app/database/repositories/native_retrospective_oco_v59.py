"""Owned DB0059 retrospective OCO terminal transition and committed readback."""

from dataclasses import dataclass, field

from sqlalchemy import select, text

from app.database.repositories import native_postsubmit_v1 as journal
from app.domain import native_retrospective_oco_schema_v59 as schema
from app.domain.source_primitives import canonical, decode, sha
from app.trade_qualification import native_retrospective_oco_facts_v1 as facts

_EVIDENCE_VERSION = "ctcc.native_retrospective_oco_terminal_journal_data.v1"
_HELD_CLASSIFICATION = "retrospective_original_oco_terminal_evidence_retained"
CLASSIFICATION = "retrospective_original_oco_full_exit_flat_sql_verified"
_PREDICATE = text(
    "SELECT public.qualification_native_retrospective_oco_flat_data_v59(:rid,:at)"
)
_FUNCTIONS_SQL = text(
    "SELECT p.proname,pg_catalog.oidvectortypes(p.proargtypes),"
    "pg_catalog.pg_get_function_result(p.oid),"
    "pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p.prosrc,'UTF8')),'hex'),"
    "p.prosecdef,p.proconfig FROM pg_catalog.pg_proc p "
    "JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='public' "
    "AND p.proname IN ('qualification_native_retrospective_oco_flat_data_v59',"
    "'qualification_reservation_update')"
)


@dataclass(frozen=True, slots=True, repr=False)
class NativeRetrospectiveOCOFlatReadbackV59:
    outcome_id: str
    terminal_data_outcome_id: str
    witness_json: bytes = field(repr=False)
    assessment: facts.NativeRetrospectiveOCOExitAssessmentV1 = field(repr=False)
    observations: tuple = field(repr=False)
    read_metadata: tuple = field(repr=False, compare=False)


def retrospective_schema_selected_v59(binding):
    profile = journal._database_profile(binding)
    return profile is not None and profile[1].observation.database_head == "0059"


async def _require_installed_schema_v59(binding, session):
    journal.need(retrospective_schema_selected_v59(binding))
    rows = tuple((await session.execute(_FUNCTIONS_SQL)).all())
    journal._source(binding)
    settings = ("search_path=pg_catalog, pg_temp",)
    journal.need(
        len(rows) == 2
        and {
            (row[0], row[1], row[2], row[3], row[4], tuple(row[5] or ()))
            for row in rows
        }
        == {
            (
                schema.FUNCTION,
                schema.FUNCTION_IDENTITY,
                "boolean",
                schema.PREDICATE_BODY_SHA256,
                False,
                settings,
            ),
            (
                "qualification_reservation_update",
                "",
                "trigger",
                schema.CURRENT_BODY_SHA256,
                False,
                settings,
            ),
        },
        "native_retrospective_oco59_installed_schema_unavailable",
    )


def _data_parent(target, rows, outcome_id):
    by_id = {row.outcome_id: row for row in rows}
    journal.need(len(by_id) == len(rows) and outcome_id in by_id)
    data = by_id[outcome_id]
    journal.need(
        data.observation_kind == "reconciliation" and data.status == "uncertain"
    )
    document = decode(data.capture_json.encode(), 140000)
    manifest_id = document["manifest_outcome_id"]
    journal.need(data.previous_sha256 == manifest_id)
    manifest, observations = journal._read_manifest(rows, manifest_id)
    raw_id = manifest["raw_manifest_outcome_id"]
    journal.need(raw_id in by_id and by_id[manifest_id].previous_sha256 == raw_id)
    raw = by_id[raw_id]
    unevaluated = {
        **{
            key: value
            for key, value in manifest.items()
            if key != "raw_manifest_outcome_id"
        },
        "computation": "not_evaluated",
        "assessment_sha256": None,
    }
    journal.need(
        raw.observation_kind == "reconciliation"
        and raw.status == "uncertain"
        and raw.capture_json.encode() == canonical(unevaluated)
    )
    actual = facts.assess_retrospective_original_oco_exit_v1(target.facts, observations)
    digest = sha(actual.receipt_json)
    journal.need(
        manifest["reservation_id"] == target.reservation_id
        and manifest["durable_lineage_sha256"] == target.facts.durable_lineage_sha256
        and manifest["assessment_sha256"] == digest
        and document
        == {
            "version": _EVIDENCE_VERSION,
            "reservation_id": target.reservation_id,
            "request_sha256": sha(target.request_json.encode()),
            "intent_sha256": target.intent.sha256,
            "manifest_outcome_id": manifest_id,
            "assessment_sha256": digest,
            "assessment_json": actual.receipt_json.decode(),
            "risk_hold_retained": True,
            "release_authority": False,
            "execution_authority": False,
            "order_retry_authority": False,
        }
    )
    return data, manifest_id, actual, observations


def _closure_document(target, data_id, manifest_id, assessment):
    inner = decode(
        decode(target.intent.canonical_json.encode(), journal.wire.MAX_NATIVE_BYTES)[
            "intent_json"
        ].encode(),
        journal.wire.MAX_NATIVE_BYTES,
    )
    return {
        "version": schema.TERMINAL_VERSION,
        "reservation_id": target.reservation_id,
        "request_sha256": sha(target.request_json.encode()),
        "intent_sha256": target.intent.sha256,
        "issued_row_sha256": target.request.issued_row_sha256,
        "original_credential_session_sha256": target.request.credential_session_sha256,
        "original_main_uid": target.facts.main_uid,
        "original_origin": target.facts.origin,
        "exact_order_json": canonical(inner["exact_order"]).decode(),
        "terminal_data_outcome_id": data_id,
        "manifest_outcome_id": manifest_id,
        "assessment_sha256": sha(assessment.receipt_json),
        "closure_body_sha256": schema.CURRENT_BODY_SHA256,
        "risk_hold_retained": False,
        "metrics_complete": False,
        "execution_authority": False,
        "order_retry_authority": False,
    }


def _transition_document(outcome_id, data_id, digest):
    return {
        "version": schema.TERMINAL_VERSION,
        "outcome_id": outcome_id,
        "terminal_data_outcome_id": data_id,
        "assessment_sha256": digest,
        "closure_body_sha256": schema.CURRENT_BODY_SHA256,
        "execution_authority": False,
        "order_retry_authority": False,
    }


def _closure_rows(rows):
    return [
        row
        for row in rows
        if decode(row.capture_json.encode(), 140000).get("version")
        == schema.TERMINAL_VERSION
    ]


async def _require_sql_closure(binding, session, outcome):
    journal.need(
        await session.scalar(
            _PREDICATE, {"rid": outcome.reservation_id, "at": outcome.recorded_at}
        )
        is True,
        "native_retrospective_oco59_sql_closure_unconfirmed",
    )
    journal._source(binding)


async def _flat_readback_locked_v59(binding, parts):
    state, source, repository, session, scope_row, _, _, metadata = parts
    await _require_installed_schema_v59(binding, session)
    target = state["target"]
    current = await journal._target_locked(
        binding, source, repository, session, scope_row, metadata
    )
    journal.need(
        current.core_json == target.core_json
        and (current.current_state, current.current_state_revision)
        == ("reconciled_flat", 4)
    )
    transition = await session.scalar(
        select(journal.Transition).filter_by(
            reservation_id=target.reservation_id, state_revision=4
        )
    )
    journal._source(binding)
    journal.need(type(transition) is journal.Transition)
    outcomes = await journal._outcomes(session, target)
    journal._source(binding)
    closures = _closure_rows(outcomes)
    if transition.reason_code != schema.TRANSITION_REASON:
        journal.need(not closures)
        return None
    journal.need(len(closures) == 1)
    outcome = closures[0]
    document = decode(outcome.capture_json.encode(), 140000)
    data_id = document["terminal_data_outcome_id"]
    data, manifest_id, assessment, observations = _data_parent(
        target, outcomes, data_id
    )
    witness = _closure_document(target, data_id, manifest_id, assessment)
    journal.need(
        outcome.observation_kind == "reconciliation"
        and outcome.status == "acknowledged"
        and outcome.previous_sha256 == data.outcome_id
        and outcome.sequence == data.sequence + 1
        and outcome.recorded_at == transition.occurred_at
        and document == witness
        and decode(transition.evidence_json.encode(), 140000)
        == _transition_document(
            outcome.outcome_id, data_id, witness["assessment_sha256"]
        )
    )
    await _require_sql_closure(binding, session, outcome)
    return NativeRetrospectiveOCOFlatReadbackV59(
        outcome.outcome_id,
        data_id,
        canonical(witness),
        assessment,
        observations,
        metadata,
    )


async def finish_native_retrospective_oco_v59(binding, result):
    """Resolve a held reservation only after exact SQL and independent readback."""
    from app.trade_qualification import native_postsubmit_reconciliation_v1 as native

    state, source = journal._source(binding)
    target = state["target"]
    verified = state.get("verified_retrospective_oco_recovery")
    journal.need(
        state["kind"] == "recovery"
        and source.control_owner is None
        and retrospective_schema_selected_v59(binding)
        and type(verified) is tuple
        and len(verified) == 4
        and type(result) is native.NativeReconciliationResultV1
        and verified[0] is result
        and result.reservation_id == target.reservation_id
        and result.classification == _HELD_CLASSIFICATION
        and result.risk_hold_retained is True
        and type(verified[1]) is facts.NativeRetrospectiveOCOExitAssessmentV1
        and sha(verified[1].receipt_json) == result.receipt_sha256
        and verified[2] == state["durable_observations"] == tuple(state["observations"])
        and state.get("verified_retrospective_oco_flat_closure") is None
    )
    async with journal._transaction(binding) as parts:
        session = parts[3]
        await _require_installed_schema_v59(binding, session)
        rows = await journal._retrospective_oco_rows_locked_v1(binding, parts)
        journal.need(
            not _closure_rows(rows)
            and rows[-1].outcome_id == result.outcome_id
            and parts[-1][8] != verified[3][8]
        )
        data, manifest_id, assessment, observations = _data_parent(
            target, rows, result.outcome_id
        )
        journal.need(assessment == verified[1] and observations == verified[2])
        witness = _closure_document(target, data.outcome_id, manifest_id, assessment)
        outcome_id = await journal._append(
            binding, parts, witness, kind="reconciliation", status="acknowledged"
        )
        outcome = await session.get(journal.Outcome, outcome_id, populate_existing=True)
        journal._source(binding)
        record = await session.get(
            journal.Reservation, target.reservation_id, populate_existing=True
        )
        journal._source(binding)
        journal.need(
            type(outcome) is journal.Outcome
            and outcome.previous_sha256 == data.outcome_id
            and type(record) is journal.Reservation
            and (record.state, record.state_revision) == ("uncertain", 3)
        )
        await _require_sql_closure(binding, session, outcome)
        record.state, record.state_revision, record.updated_at = (
            "reconciled_flat",
            4,
            outcome.recorded_at,
        )
        parts[2]._journal(
            session,
            record,
            "uncertain",
            schema.TRANSITION_REASON,
            outcome.recorded_at,
            canonical(
                _transition_document(
                    outcome_id, data.outcome_id, witness["assessment_sha256"]
                )
            ).decode(),
        )
        await session.flush()
        journal._source(binding)
        written = parts[-1]
    async with journal._transaction(binding) as parts:
        closed = await _flat_readback_locked_v59(binding, parts)
        journal.need(
            type(closed) is NativeRetrospectiveOCOFlatReadbackV59
            and closed.outcome_id == outcome_id
            and closed.terminal_data_outcome_id == result.outcome_id
            and closed.witness_json == canonical(witness)
            and closed.assessment == verified[1]
            and closed.observations == verified[2]
            and closed.read_metadata[8] != written[8]
        )
    settled = native.NativeReconciliationResultV1(
        target.reservation_id,
        CLASSIFICATION,
        closed.outcome_id,
        sha(closed.assessment.receipt_json),
        False,
    )
    state["verified_retrospective_oco_flat_closure"] = closed
    state["verified_retrospective_oco_recovery"] = (
        settled,
        closed.assessment,
        closed.observations,
        closed.read_metadata,
    )
    return settled


async def read_native_retrospective_oco_flat_v59(binding):
    """Verify an existing terminal tombstone twice without a new mutation."""
    state, source = journal._source(binding)
    journal.need(state["kind"] == "recovery" and source.control_owner is None)
    if not retrospective_schema_selected_v59(binding):
        return None
    if state["target"].current_state != "reconciled_flat":
        return None
    async with journal._transaction(binding) as parts:
        first = await _flat_readback_locked_v59(binding, parts)
        first_xid = parts[-1][8]
    async with journal._transaction(binding) as parts:
        second = await _flat_readback_locked_v59(binding, parts)
        journal.need(first == second and parts[-1][8] != first_xid)
    state["verified_retrospective_oco_flat_closure"] = second
    return second
