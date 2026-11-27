"""Exact restricted projection DATA for the one-use Notion issuer."""

from sqlalchemy import select

from app.database.models.submission_reporting import (
    QualificationReportProjectionReceipt as Projection,
)
from app.database.models.submission_reporting import QualificationReportSpool as Spool
from app.database.repositories import native_closed_reporting_v55 as reports
from app.domain import native_retrospective_report_schema_v60 as retrospective
from app.domain.source_primitives import canonical, decode
from app.trade_evidence import native_current58_reporting_v1 as current
from app.trade_evidence import outbox, post_submit

READBACK_STAGES = (
    "lease",
    "catalog",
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


async def _read_current58_notion_projection_v1(binding, *, key, stage):
    return await _read_restricted_notion_projection_v1(
        binding, key=key, stage=stage, head="0058"
    )


async def _read_restricted_notion_projection_v1(binding, *, key, stage, head):
    from app.trade_evidence import native_notion_delivery_source_v55 as source

    reports._need(key is source._REPOSITORY_KEY_V55)
    if head == "0060":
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
    selected, _ = context(cap, key=current._CONTEXT_KEY_V1)
    factory, root, report_id, namespace, expected = (
        source._replay_actual_reporting_factory_v55(
            binding, key=reports._SOURCE_FACTORY_KEY_V55
        )
    )
    reports._need(factory is selected.writer_factory)

    def check():
        reports._need(replay_lease(binding, key=lease_key) is cap)
        source._replay_actual_reporting_factory_v55(
            binding, key=reports._SOURCE_FACTORY_KEY_V55
        )

    stage[0] = "catalog"
    async with transaction(cap, key=current._CONTEXT_KEY_V1) as session:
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
        reports._need(len(rows) == 1 and type(rows[0]) is Spool)
        spool = rows[0]
        stage[0] = "lineage"
        outcome, report, policy = await reports._replay_native_terminal_spool(
            session, spool
        )
        check()
        reports._need(type(report) is reports.NativeTerminalReportDataV55)
        if head == "0060":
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
                "schema_version": "ctcc.native_historical_notion_projection.v1",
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
            }
        )
        reports._need(0 < len(proof) <= 65536)
        stage[0] = "commit"
    check()
    return reports.NativeNotionProjectionReadbackV55(proof, tuple(metadata), session)
