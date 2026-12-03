"""Exact restricted projection DATA for the one-use Notion issuer."""

from contextlib import AsyncExitStack, asynccontextmanager

from sqlalchemy import select, text

from app.core import native_locked_demo_control_0056_v1 as locked
from app.database.models.qualification_ledger import QualificationReservation
from app.database.models.submission_reporting import (
    QualificationReportProjectionReceipt as Projection,
)
from app.database.models.submission_reporting import QualificationReportSpool as Spool
from app.database.repositories import native_closed_reporting_v55 as reports
from app.database.repositories import (
    native_stopped_demo_local_observation_0062_v1 as stopped,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_retrospective_report_schema_v60 as retrospective
from app.domain.source_primitives import canonical, decode, sha
from app.trade_evidence import native_current58_reporting_v1 as current
from app.trade_evidence import outbox, post_submit
from app.trade_qualification import demo_control as control
from app.trade_qualification.reservations import LedgerScope

_STOPPED63_ORIGIN = text("""
SELECT s.spool_id, r.account_id, r.environment, r.settlement_currency
FROM public.qualification_report_spool AS s
JOIN public.qualification_reservations AS r
  ON r.reservation_id=s.reservation_id
WHERE s.report_id=:report_id AND s.queue_namespace=:namespace
  AND s.eligible IS TRUE
LIMIT 2
""")

READBACK_STAGES = (
    "lease",
    "catalog",
    "stopped_control",
    "spool",
    "lineage",
    "projection",
    "local_pair",
    "metadata",
    "proof",
    "commit",
)


class Current58NotionProjectionRefused(ValueError):
    def __init__(self, stage):
        reports._need(stage in READBACK_STAGES)
        self.stage = stage
        super().__init__("current58_notion_projection_refused")


async def read_current58_notion_projection_v1(binding, *, key):
    stage = ["lease"]
    try:
        return await _read_current58_notion_projection_v1(binding, key=key, stage=stage)
    except Exception:  # noqa: BLE001 -- fixed source-defined phase only, never SQL or private values.
        raise Current58NotionProjectionRefused(stage[0]) from None


async def read_retrospective60_notion_projection_v1(binding, *, key):
    stage = ["lease"]
    try:
        return await _read_restricted_notion_projection_v1(
            binding, key=key, stage=stage, head="0060"
        )
    except Exception:  # noqa: BLE001 -- fixed stage only; redact private SQL/data.
        raise Current58NotionProjectionRefused(stage[0]) from None


async def read_retrospective63_notion_projection_v1(binding, *, key):
    """Read a retained v60 report under the current stopped DB0063 catalog."""
    stage = ["lease"]
    try:
        return await _read_restricted_notion_projection_v1(
            binding, key=key, stage=stage, head="0063"
        )
    except Exception:  # noqa: BLE001 -- fixed stage; never expose stopped account data.
        raise Current58NotionProjectionRefused(stage[0]) from None


async def read_retrospective64_notion_projection_v1(binding, *, key):
    """Read a retained v60 report in a verified stopped DB0064 transaction."""
    stage = ["lease"]
    try:
        return await _read_restricted_notion_projection_v1(
            binding, key=key, stage=stage, head="0064"
        )
    except Exception:  # noqa: BLE001 -- fixed stage only, never route or SQL data.
        raise Current58NotionProjectionRefused(stage[0]) from None


async def _read_current58_notion_projection_v1(binding, *, key, stage):
    return await _read_restricted_notion_projection_v1(
        binding, key=key, stage=stage, head="0058"
    )


async def _stopped_report_origin(session, report_id, namespace):
    rows = (
        await session.execute(
            _STOPPED63_ORIGIN, {"report_id": report_id, "namespace": namespace}
        )
    ).all()
    reports._need(len(rows) == 1 and type(rows[0][1]) is str)
    spool_id, uid, environment, currency = rows[0]
    reports._need(
        type(spool_id) is str and environment == "demo" and currency == "USDT"
    )
    scope = LedgerScope(
        environment=environment, account_id=uid, settlement_currency=currency
    )
    return spool_id, uid, scope


@asynccontextmanager
async def _held_stopped_report(
    session, selected, identity, report_id, namespace, *, head
):
    """Bind the real stopped account in the verified reporting transaction."""
    reports._need(head in ("0063", "0064"))
    spool_id, uid, scope = await _stopped_report_origin(session, report_id, namespace)
    profile = profiles.from_head(head)
    snapshot_sql = stopped._SNAPSHOT_0064 if head == "0064" else stopped._SNAPSHOT_0063
    async with locked.held_native_writer_control_0056_v1(
        selected,
        session,
        control.ControlScope(scope.environment, uid),
        roles=identity,
        purpose=locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION,
        profile=profile,
    ) as held:

        async def read_stopped_digest():
            held.check_held()
            scopes = (await session.execute(stopped._SCOPES, {"uid": uid})).all()
            held.check_held()
            snapshot = (
                (
                    await session.execute(
                        snapshot_sql,
                        {
                            "uid": uid,
                            "control_revision": held.observation.control.state.revision,
                        },
                    )
                )
                .mappings()
                .one()
            )
            held.check_held()
            observed = stopped._observation(
                scopes, snapshot, held.observation, scope, database_head=head
            )
            return _stopped_digest(observed)

        yield spool_id, uid, await read_stopped_digest(), read_stopped_digest


def _stopped_digest(observed):
    document = {
        "account_binding_sha256": observed.account_binding_sha256,
        "control_revision": observed.control_revision,
        "control_event_sha256": observed.control_event_sha256,
        "shared_control_revision": observed.shared_control_revision,
        "shared_state_sha256": observed.shared_state_sha256,
        "scope_revisions": observed.scope_revisions,
        "mirror_checkpoint_sha256": observed.mirror_checkpoint_sha256,
        "inventory": observed.inventory,
        "legacy_exposure": observed.legacy_exposure,
    }
    reports._need(observed.owner_only_verified is True)
    return sha(canonical(document))


async def _read_restricted_notion_projection_v1(binding, *, key, stage, head):
    from app.trade_evidence import native_notion_delivery_source_v55 as source

    reports._need(key is source._REPOSITORY_KEY_V55)
    if head == "0064":
        transaction = current.retrospective64_reporting_transaction_v1

        def replay():
            return source._replay_retrospective64_reporting_lease_v1(
                binding,
                key=source._RETROSPECTIVE64_KEY_V1,
                factory_key=reports._SOURCE_FACTORY_KEY_V55,
            )

        cap, selected, identity, factory_context = replay()

        def check():
            reports._need(replay()[0] is cap)

    else:
        if head == "0063":
            replay_lease = source._replay_retrospective63_reporting_lease_v1
            lease_key = source._RETROSPECTIVE63_KEY_V1
            context = current.retrospective63_reporting_context_v1
            transaction = current.retrospective63_reporting_transaction_v1
        elif head == "0060":
            replay_lease = source._replay_retrospective60_reporting_lease_v1
            lease_key = source._RETROSPECTIVE60_KEY_V1
            context = current.retrospective60_reporting_context_v1
            transaction = current.retrospective60_reporting_transaction_v1
        else:
            reports._need(head == "0058")
            replay_lease = source._replay_current58_reporting_lease_v1
            lease_key = source._CURRENT58_KEY_V1
            context = current.current58_reporting_context_v1
            transaction = current.current58_reporting_transaction_v1
        cap = replay_lease(binding, key=lease_key)
        selected, identity = context(cap, key=current._CONTEXT_KEY_V1)
        factory_context = source._replay_actual_reporting_factory_v55(
            binding, key=reports._SOURCE_FACTORY_KEY_V55
        )

        def check():
            reports._need(replay_lease(binding, key=lease_key) is cap)
            source._replay_actual_reporting_factory_v55(
                binding, key=reports._SOURCE_FACTORY_KEY_V55
            )

    factory, root, report_id, namespace, expected = factory_context
    reports._need(factory is selected.writer_factory)

    stopped_report = head in ("0063", "0064")
    stage[0] = "catalog"
    async with (
        transaction(cap, key=current._CONTEXT_KEY_V1) as session,
        AsyncExitStack() as locks,
    ):
        stopped_spool_id = stopped_uid = stopped_sha256 = read_stopped_digest = None
        if stopped_report:
            stage[0] = "stopped_control"
            (
                stopped_spool_id,
                stopped_uid,
                stopped_sha256,
                read_stopped_digest,
            ) = await locks.enter_async_context(
                _held_stopped_report(
                    session, selected, identity, report_id, namespace, head=head
                )
            )
            check()
        stage[0] = "spool"
        rows = tuple(
            (
                await session.scalars(
                    select(Spool)
                    .filter_by(report_id=report_id, queue_namespace=namespace)
                    .limit(2)
                )
            ).all()
        )
        check()
        reports._need(
            len(rows) == 1
            and type(rows[0]) is Spool
            and (not stopped_report or rows[0].spool_id == stopped_spool_id)
        )
        spool = rows[0]
        stage[0] = "lineage"
        outcome, report, policy = await reports._replay_native_terminal_spool(
            session, spool, physical_head="0064" if head == "0064" else None
        )
        check()
        if stopped_report:
            reservation = await session.get(
                QualificationReservation, spool.reservation_id, populate_existing=True
            )
            reports._need(
                type(reservation) is QualificationReservation
                and reservation.environment == "demo"
                and reservation.account_id == stopped_uid
                and reservation.settlement_currency == "USDT"
            )
            check()
        reports._need(type(report) is reports.NativeTerminalReportDataV55)
        if head in ("0060", "0063", "0064"):
            reports._need(
                decode(outcome.capture_json.encode(), 140000).get("version")
                == retrospective.READY_VERSION
            )
        stage[0] = "projection"
        projection = await session.get(
            Projection, spool.spool_id, populate_existing=True
        )
        check()
        reports._need(
            type(projection) is Projection
            and projection.envelope_sha256 == expected
            and projection.report_sha256 == spool.report_sha256
            and projection.policy_sha256 == spool.policy_sha256
            and projection.queue_namespace == namespace
            and projection.verified_at >= spool.created_at
        )
        stage[0] = "local_pair"
        view = outbox.validate_outbox_view(
            outbox.read_job(root, report_id, clock=outbox.actual_utc)
        )
        reports._need(
            view.envelope.envelope_sha256 == expected
            and view.envelope.payload
            == post_submit._outbox_payload(report, spool.report_sha256)
            and view.envelope.policy == policy
        )
        stage[0] = "metadata"
        metadata = await reports.lineage55._metadata(session)
        check()
        stage[0] = "proof"
        proof = canonical(
            {
                "schema_version": {
                    "0063": "ctcc.native_historical_notion_projection.v2",
                    "0064": "ctcc.native_historical_notion_projection.v3",
                }.get(head, "ctcc.native_historical_notion_projection.v1"),
                "database_head": head,
                "spool_id": spool.spool_id,
                "outcome_id": outcome.outcome_id,
                "reservation_id": spool.reservation_id,
                "report_id": report_id,
                "report_sha256": spool.report_sha256,
                "policy_sha256": spool.policy_sha256,
                "policy_json": spool.policy_json,
                "queue_namespace": namespace,
                "created_at": spool.created_at.isoformat(),
                "projection_verified_at": projection.verified_at.isoformat(),
                "envelope_sha256": expected,
                "payload_json": view.envelope.payload.model_dump_json(round_trip=True),
                "execution_authority": False,
                "order_retry_authority": False,
                **(
                    {"stopped_control_sha256": stopped_sha256} if stopped_report else {}
                ),
            }
        )
        reports._need(0 < len(proof) <= 65536)
        if head == "0064":
            stage[0] = "stopped_control"
            reports._need(
                read_stopped_digest is not None
                and await read_stopped_digest() == stopped_sha256
            )
            check()
        stage[0] = "commit"
    check()
    return reports.NativeNotionProjectionReadbackV55(proof, tuple(metadata), session)
