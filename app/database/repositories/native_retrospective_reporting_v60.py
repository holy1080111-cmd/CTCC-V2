"""Rebuild and spool a committed retrospective Demo closure on the reporting profile."""

import asyncio
from dataclasses import dataclass, field
from types import SimpleNamespace

from sqlalchemy import select, text

from app.config.settings import get_settings
from app.database.models.demo_control import DemoAccountControl
from app.database.models.qualification_ledger import QualificationAccountScope as Scope
from app.database.models.qualification_ledger import (
    QualificationReservation as Reservation,
)
from app.database.models.qualification_ledger import (
    QualificationReservationTransition as Transition,
)
from app.database.models.submission_reporting import QualificationReportSpool as Spool
from app.database.repositories import native_closed_reporting_0056_v1 as writer
from app.database.repositories import native_closed_reporting_v55 as existing
from app.database.repositories import native_postsubmit_v1 as journal
from app.database.repositories import native_retrospective_oco_v59 as closure
from app.database.repositories.submission_reporting import (
    SubmissionReportingError,
    spool_identity,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_retrospective_oco_schema_v59 as old_schema
from app.domain import native_retrospective_report_schema_v60 as schema
from app.domain.native_clock import native_stamp
from app.domain.source_primitives import canonical, decode, sha, utc_from_ns
from app.trade_evidence import native_closed_forensics_v55 as mapper
from app.trade_evidence import outbox
from app.trade_evidence.submission_reporting import pin, policy_record, queue
from app.trade_qualification import native_ledger_contracts_v2 as wire
from app.trade_qualification import native_reconciliation_facts_v1 as facts

_ELIGIBLE = text(
    "SELECT public.qualification_native_report_eligible_v55(:oid,:rid,:report,:policy)"
)
_XID = text("SELECT pg_current_xact_id()::text")
_UID_LOCK = text("SELECT pg_advisory_xact_lock(:key)")
_OUTCOME_BYTES = text("""
    SELECT count(*), coalesce(sum(octet_length(capture_json)+octet_length(outcome_json)),0)
    FROM public.qualification_submission_outcomes WHERE reservation_id=:rid
""")


@dataclass(frozen=True, slots=True)
class RetrospectiveReportSpoolReadbackV60:
    spool_id: str
    report_sha256: str
    status: str = field(default="durable_pending_projection", init=False)
    execution_authority: bool = field(default=False, init=False)
    order_retry_authority: bool = field(default=False, init=False)


@dataclass(frozen=True, slots=True, repr=False)
class _ClosureReportV60:
    report: mapper.NativeRetrospectiveOCOForensicsDataV59
    request: wire.NativeReservationRequestV4
    rows: tuple
    closure_index: int
    link: dict
    client_order_id: str


def _need(value):
    if value is not True:
        raise SubmissionReportingError(
            "native_retrospective_report_v60_unavailable"
        ) from None


def _captured(row):
    raw = row.capture_json.encode()
    document = decode(raw, 140000)
    _need(canonical(document) == raw)
    return document


async def _load_closure_report(session, reservation):
    _need(
        type(reservation) is Reservation
        and (reservation.environment, reservation.settlement_currency)
        == ("demo", "USDT")
        and (reservation.state, reservation.state_revision) == ("reconciled_flat", 4)
    )
    request = wire.checked_request(
        wire.NativeReservationRequestV4.model_validate_json(
            reservation.request_json, strict=True
        )
    )
    _need(
        wire.canonical_request(request) == reservation.request_json
        and sha(reservation.request_json.encode()) == reservation.request_sha256
        and request.scope.account_id == reservation.account_id
        and _request_matches_reservation(request, reservation)
    )
    transitions = (
        await session.scalars(
            select(Transition)
            .filter(
                Transition.reservation_id == reservation.reservation_id,
                Transition.state_revision.in_((2, 4)),
            )
            .order_by(Transition.state_revision)
        )
    ).all()
    _need(len(transitions) == 2)
    intent, terminal = transitions
    _need(
        (intent.state_revision, intent.from_state, intent.to_state)
        == (2, "reserved", "consumed")
        and (terminal.state_revision, terminal.from_state, terminal.to_state)
        == (4, "uncertain", "reconciled_flat")
        and terminal.reason_code == old_schema.TRANSITION_REASON
        and terminal.occurred_at == reservation.updated_at
        and type(intent.evidence_json) is str
        and type(terminal.evidence_json) is str
    )
    retained = (
        await session.execute(_OUTCOME_BYTES, {"rid": reservation.reservation_id})
    ).one()
    _need(
        1 <= retained[0] <= 4096
        and retained[1] + len(reservation.request_json.encode()) <= 16 * 1024 * 1024
    )
    intent_sha = sha(intent.evidence_json.encode())
    replay_target = SimpleNamespace(
        reservation_id=reservation.reservation_id,
        request=request,
        request_json=reservation.request_json,
        intent=SimpleNamespace(canonical_json=intent.evidence_json, sha256=intent_sha),
    )
    rows = await journal._outcomes(session, replay_target)
    outcomes = {row.outcome_id: row for row in rows}
    _need(
        len(outcomes) == len(rows)
        and rows[0].observation_kind == "initial"
        and all(row.intent_transition_id == intent.id for row in rows)
    )
    transition = decode(terminal.evidence_json.encode(), 140000)
    closed = outcomes[pin(transition["outcome_id"])]
    witness = _captured(closed)
    data = outcomes[pin(witness["terminal_data_outcome_id"])]
    data_document = _captured(data)
    assessment = decode(data_document["assessment_json"].encode(), 140000)
    replay_target.facts = facts.NativeReconciliationTargetV1(
        request,
        reservation.request_json,
        intent.evidence_json,
        intent_sha,
        reservation.reservation_id,
        witness["original_main_uid"],
        witness["original_origin"],
        request.credential_session_sha256,
        pin(assessment["durable_lineage_sha256"]),
    )
    binding_data, manifest_id, observed, observations = closure._data_parent(
        replay_target, rows, data.outcome_id
    )
    digest = sha(observed.receipt_json)
    _need(
        binding_data is data
        and closed is rows[closed.sequence - 1]
        and closed.observation_kind == "reconciliation"
        and closed.status == "acknowledged"
        and closed.sequence == data.sequence + 1
        and closed.previous_sha256 == data.outcome_id
        and closed.recorded_at == terminal.occurred_at
        and witness
        == closure._closure_document(
            replay_target, data.outcome_id, manifest_id, observed
        )
        and terminal.evidence_json.encode()
        == canonical(
            closure._transition_document(closed.outcome_id, data.outcome_id, digest)
        )
    )
    report = mapper.reconstruct_native_retrospective_oco_forensics_v59(
        replay_target.facts, observations
    )
    _need(
        type(report) is mapper.NativeRetrospectiveOCOForensicsDataV59
        and 1 <= len(report.receipt_json) <= schema.REPORT_MAX_BYTES
        and report.analysis.inputs.candidate.report_id == reservation.report_id
        and report.analysis.position_status == "flat"
        and report.analysis.metrics_complete is False
        and report.report_eligible
        is report.execution_authority
        is report.order_retry_authority
        is False
    )
    return _ClosureReportV60(
        report,
        request,
        rows,
        closed.sequence - 1,
        {
            "reservation_id": reservation.reservation_id,
            "request_sha256": reservation.request_sha256,
            "intent_sha256": intent_sha,
            "closure_outcome_id": closed.outcome_id,
            "terminal_data_outcome_id": data.outcome_id,
            "manifest_outcome_id": manifest_id,
            "terminal_assessment_sha256": digest,
            "execution_authority": False,
            "order_retry_authority": False,
        },
        decode(witness["exact_order_json"].encode())["clOrdId"],
    )


def _request_matches_reservation(request, reservation):
    return (
        request.scope.environment == reservation.environment
        and request.scope.settlement_currency == reservation.settlement_currency
        and request.origin.original_event_key == reservation.original_event_key
        and request.origin.candidate.report_id == reservation.report_id
        and request.origin.candidate.direction == reservation.direction
        and request.risk_inputs.instrument.instrument_id == reservation.instrument_id
        and request.origin.deadline == reservation.deadline
    )


def _forensic_document(closure_data):
    report = closure_data.report.receipt_json
    return {
        **closure_data.link,
        "version": schema.FORENSICS_VERSION,
        "forensics_json": report.decode(),
        "forensics_sha256": sha(report),
    }


def _ready_document(closure_data, forensic_id, policy_sha):
    return {
        **closure_data.link,
        "version": schema.READY_VERSION,
        "forensics_outcome_id": forensic_id,
        "report_sha256": sha(closure_data.report.receipt_json),
        "policy_sha256": policy_sha,
        "report_policy_version": schema.REPORT_POLICY_VERSION,
        "report_policy_sha256": schema.REPORT_POLICY_SHA256,
    }


async def _replay_spool(session, spool, data, *, physical_head="0060"):
    _need(type(physical_head) is str and physical_head in ("0060", "0064"))
    eligibility = _ELIGIBLE
    if physical_head == "0064":
        from app.domain.native_retained_report_schema_v64 import REPORT_FUNCTION

        eligibility = text(
            f"SELECT public.{REPORT_FUNCTION}(:oid,:rid,:report,:policy)"
        )
    _need(type(spool) is Spool and spool.eligible is True)
    following = data.rows[data.closure_index + 1 :]
    _need(len(following) == 2)
    forensic, ready = following
    policy, policy_json, policy_sha = policy_record(outbox.OutboxPolicy())
    report = data.report.receipt_json
    report_sha = sha(report)
    _need(
        _captured(forensic) == _forensic_document(data)
        and _captured(ready) == _ready_document(data, forensic.outcome_id, policy_sha)
        and all(
            row.observation_kind == "reconciliation" and row.status == "acknowledged"
            for row in following
        )
        and ready.outcome_id == spool.outcome_id
        and ready.recorded_at == spool.created_at
        and data.link["reservation_id"] == spool.reservation_id
        and data.report.analysis.inputs.candidate.report_id == spool.report_id
        and spool.report_bytes == report
        and spool.report_sha256 == report_sha
        and spool.policy_json == policy_json
        and spool.policy_sha256 == policy_sha
        and spool.spool_id
        == spool_identity(
            ready.outcome_id, report_sha, policy_sha, queue(spool.queue_namespace)
        )
        and await session.scalar(
            eligibility,
            {
                "oid": ready.outcome_id,
                "rid": spool.reservation_id,
                "report": report_sha,
                "policy": policy_sha,
            },
        )
        is True
    )
    view = existing.NativeTerminalReportDataV55(
        data.report.analysis.inputs.candidate,
        spool.report_id,
        data.request.origin.candidate.strategy,
        data.client_order_id,
        data.request.origin.publication_completed_at,
        data.rows[0].recorded_at,
    )
    _need(view.evidence_completed_at <= view.completed_at)
    return ready, view, policy


async def replay_retrospective_terminal_spool_data_v60(
    session, spool, *, physical_head="0060"
):
    """Call only inside the exact verified reporting writer transaction."""
    _need(type(spool) is Spool and spool.eligible is True)
    _, reservation = await _lock_stopped_scope(session, spool.reservation_id)
    return await _replay_spool(
        session,
        spool,
        await _load_closure_report(session, reservation),
        physical_head=physical_head,
    )


async def _append_report_outcome(session, scope, previous, document):
    recorded_at = utc_from_ns(native_stamp()["utc_ns"])
    _need(recorded_at >= max(scope.updated_at, previous.recorded_at))
    scope.ledger_revision += 1
    scope.updated_at = recorded_at
    capture_raw = canonical(document)
    _need(1 <= len(capture_raw) <= 140000)
    columns = {
        "reservation_id": previous.reservation_id,
        "intent_transition_id": previous.intent_transition_id,
        "intent_sha256": previous.intent_sha256,
        "exchange_request_sha256": previous.exchange_request_sha256,
        "sequence": previous.sequence + 1,
        "previous_sha256": previous.outcome_id,
        "observation_kind": "reconciliation",
        "status": "acknowledged",
        "capture_sha256": sha(capture_raw),
        "ledger_revision": scope.ledger_revision,
    }
    raw = canonical(
        {
            **columns,
            "version": "ctcc.native_submission_outcome.v1",
            "request_sha256": document["request_sha256"],
            "recorded_at": recorded_at.isoformat(),
            "observed_at": recorded_at.isoformat(),
            "execution_authority": False,
            "order_retry_authority": False,
        }
    )
    await session.flush()
    row = journal.Outcome(
        **columns,
        outcome_id=sha(raw),
        capture_json=capture_raw.decode(),
        outcome_json=raw.decode(),
        recorded_at=recorded_at,
        observed_at=recorded_at,
    )
    session.add(row)
    await session.flush()
    return row


async def _lock_stopped_scope(session, reservation_id):
    first = await session.get(Reservation, reservation_id)
    _need(
        type(first) is Reservation
        and first.environment == "demo"
        and first.settlement_currency == "USDT"
    )
    keys = first.environment, first.account_id, first.settlement_currency
    request_scope = wire.ledger.LedgerScope(
        environment=keys[0], account_id=keys[1], settlement_currency=keys[2]
    )
    await session.execute(
        _UID_LOCK, {"key": journal.ledger._account_uid_lock_key(request_scope)}
    )
    control = await session.get(DemoAccountControl, keys[:2], with_for_update=True)
    _need(
        type(control) is DemoAccountControl
        and control.emergency_stop is True
        and control.arm_request_id is control.arm_expires_at is None
    )
    scope = await session.get(Scope, keys, with_for_update=True)
    reservation = await session.get(Reservation, reservation_id, populate_existing=True)
    _need(
        type(scope) is Scope
        and type(reservation) is Reservation
        and (
            reservation.environment,
            reservation.account_id,
            reservation.settlement_currency,
        )
        == keys
    )
    return scope, reservation


async def _persist_held(session, scope, reservation, namespace):
    data = await _load_closure_report(session, reservation)
    spool = (
        await session.execute(
            select(Spool).filter_by(
                reservation_id=reservation.reservation_id, eligible=True
            )
        )
    ).scalar_one_or_none()
    if spool is None:
        _need(data.closure_index == len(data.rows) - 1)
        _, policy_json, policy_sha = policy_record(outbox.OutboxPolicy())
        report = data.report.receipt_json
        report_sha = sha(report)
        forensic = await _append_report_outcome(
            session, scope, data.rows[-1], _forensic_document(data)
        )
        ready = await _append_report_outcome(
            session,
            scope,
            forensic,
            _ready_document(data, forensic.outcome_id, policy_sha),
        )
        spool = Spool(
            spool_id=spool_identity(
                ready.outcome_id, report_sha, policy_sha, namespace
            ),
            outcome_id=ready.outcome_id,
            reservation_id=reservation.reservation_id,
            report_id=reservation.report_id,
            report_bytes=report,
            report_sha256=report_sha,
            policy_json=policy_json,
            policy_sha256=policy_sha,
            queue_namespace=namespace,
            eligible=True,
            created_at=ready.recorded_at,
        )
        session.add(spool)
        await session.flush()
        data = await _load_closure_report(session, reservation)
    _need(spool.queue_namespace == namespace)
    await _replay_spool(session, spool, data)
    return spool


async def persist_retrospective_report_v60(selected, *, expected_roles, reservation_id):
    """Commit one report plus READY and spool, then replay through another session."""
    try:
        requested = pin(reservation_id)
        settings = get_settings()
        _need(settings.submission_outbox_enabled is True)
        namespace = queue(settings.submission_outbox_queue_namespace)
        pins = writer._factory_pins(selected)
        factory, engine, names, _ = pins
        route = writer.locked._direct_tls_route(engine)
        profile = writer._profile_from_expected_identity(expected_roles)
        _need(profile is profiles.DB0060)
        async with asyncio.timeout(30):
            roles = await writer._require_matching_roles(selected, expected_roles)
            async with (
                factory() as session,
                session.begin(),
                writer._verified_terminal_writer(
                    session, engine, roles, names, route, profile=profile
                ),
            ):
                scope, reservation = await _lock_stopped_scope(session, requested)
                _need(
                    get_settings() is settings
                    and writer._factory_pins(selected) == pins
                )
                spool = await _persist_held(session, scope, reservation, namespace)
                spool_id, report_sha = spool.spool_id, spool.report_sha256
                xid = await session.scalar(_XID)
                _need(type(xid) is str and xid.isascii() and xid.isdecimal())
            async with (
                factory() as readback,
                readback.begin(),
                writer._verified_terminal_writer(
                    readback, engine, roles, names, route, profile=profile
                ),
            ):
                observed_xid = await readback.scalar(_XID)
                _need(
                    readback is not session
                    and type(observed_xid) is str
                    and observed_xid.isascii()
                    and observed_xid.isdecimal()
                    and observed_xid != xid
                )
                saved = await readback.get(Spool, spool_id)
                _need(
                    type(saved) is Spool
                    and saved.reservation_id == requested
                    and saved.report_sha256 == report_sha
                    and saved.queue_namespace == namespace
                )
                await replay_retrospective_terminal_spool_data_v60(readback, saved)
        _need(get_settings() is settings and writer._factory_pins(selected) == pins)
        return RetrospectiveReportSpoolReadbackV60(spool_id, report_sha)
    except (asyncio.CancelledError, SubmissionReportingError):
        raise
    except Exception:  # noqa: BLE001 -- never expose SQL or private retained rows.
        _need(False)
