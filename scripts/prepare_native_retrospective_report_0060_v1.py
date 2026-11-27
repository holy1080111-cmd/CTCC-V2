"""Prepare and project one committed retrospective Demo report on DB0060."""

import asyncio
from dataclasses import asdict
from pathlib import Path

from app.config.settings import get_settings
from app.core.native_role_identity_0056_v2 import (
    observe_restricted_role_identity_0056_v2,
)
from app.database.repositories import native_closed_reporting_0056_v1 as projection
from app.database.repositories import native_retrospective_reporting_v60 as reporting
from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical
from app.trade_evidence import native_current58_reporting_v1 as leases
from app.trade_evidence.submission_reporting import pin
from scripts import manifest
from scripts.windows_tool_0058_v1 import PrivateParser

_SOURCE = Path(__file__).resolve().parents[1]


async def prepare_configured_native_retrospective_report_0060_v1(*, reservation_id):
    requested = pin(reservation_id)
    settings = get_settings()
    leases.require_retrospective60_reporting_settings_v1(settings, delivery=False)
    source_manifest = manifest.read_manifest(_SOURCE / "MANIFEST.sha256")
    reporting._need(manifest.build_manifest(_SOURCE) == source_manifest)
    root, namespace = projection._configured_projection_queue(settings)
    selected = selectors.select_configured_native_demo_factories_v2()
    try:
        profile = profiles.from_head("0060")
        roles = await observe_restricted_role_identity_0056_v2(
            selected, source=_SOURCE, profile=profile
        )
        leases.require_retrospective60_reporting_settings_v1(settings, delivery=False)
        durable = await reporting.persist_retrospective_report_v60(
            selected, expected_roles=roles, reservation_id=requested
        )
        leases.require_retrospective60_reporting_settings_v1(settings, delivery=False)
        projected = await projection._project_terminal_report_0056_v1(
            selected,
            spool_id=durable.spool_id,
            root=root,
            queue_namespace=namespace,
            expected_roles=roles,
        )
        reporting._need(
            projected.database_head == "0060"
            and projected.local_outbox_verified is True
            and projected.report_sha256 == durable.report_sha256
        )
    finally:
        try:
            await selectors._dispose_failed_selection_factories_v2(selected)
        finally:
            async with asyncio.timeout(5):
                await selected.writer_factory.kw["bind"].dispose()
    leases.require_retrospective60_reporting_settings_v1(settings, delivery=False)
    reporting._need(manifest.build_manifest(_SOURCE) == source_manifest)
    return asdict(projected)


def main(argv=None):
    parser = PrivateParser(allow_abbrev=False, description=__doc__)
    parser.add_argument("--reservation-id", required=True, type=pin)
    safety = {
        "execution_authority": False,
        "delivery_authority": False,
        "venue_requests": 0,
        "order_writes": 0,
        "notion_writes": 0,
    }
    try:
        output = asyncio.run(
            prepare_configured_native_retrospective_report_0060_v1(
                **vars(parser.parse_args(argv))
            )
        )
    except (Exception, KeyboardInterrupt, asyncio.CancelledError):  # noqa: BLE001 -- private settings, SQL and evidence stay redacted.
        print(canonical({"status": "REPORT_UNCONFIRMED", **safety}).decode("ascii"))
        return 1
    print(
        canonical({"status": "LOCAL_PROJECTION_VERIFIED", **output, **safety}).decode(
            "ascii"
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
