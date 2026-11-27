"""Check real DB0060 source issuance in a fresh SQL-only process."""

import asyncio
import hashlib
import json
import os
import re
from pathlib import Path

from sqlalchemy.engine import make_url

from scripts import manifest
from tests.integration.native_current58_reporting_child_v1 import restrict_socket_routes

ROOT = Path(__file__).resolve().parents[2]
STAGE = ["fixture"]


def _need(condition):
    if condition is not True:
        raise ValueError("retrospective60_reporting_child_refused")


async def _check():
    _need(os.environ.get("CTCC_RETROSPECTIVE60_HERMETIC_CHILD") == "1")
    expected = os.environ["CTCC_EXPECTED_REPORTING_MANIFEST_SHA256"]
    manifest_path = ROOT / "MANIFEST.sha256"
    _need(
        hashlib.sha256(manifest_path.read_bytes()).hexdigest() == expected
        and manifest.read_manifest(manifest_path) == manifest.build_manifest(ROOT)
    )
    urls = tuple(
        make_url(os.environ[name])
        for name in (
            "DATABASE_URL",
            "OKX_DEMO_NATIVE_CUSTODY_DATABASE_URL",
            "OKX_DEMO_NATIVE_FRAME_READER_DATABASE_URL",
        )
    )
    _need(
        all(
            url.drivername == "postgresql+asyncpg"
            and url.password is None
            and not url.query
            and re.fullmatch(r"ctcc-final-[a-f0-9]{12}-postgres", url.host or "")
            is not None
            and re.fullmatch(r"ctcc_demo59_[a-f0-9]{12}", url.database or "")
            is not None
            and re.fullmatch(r"ctcc_demo59_[wcf]_[a-f0-9]{12}", url.username or "")
            is not None
            and url.username.rsplit("_", 1)[-1] == url.database.rsplit("_", 1)[-1]
            for url in urls
        )
        and len({(url.host, url.port, url.database) for url in urls}) == 1
        and len({url.username for url in urls}) == 3
    )
    denied_socket = restrict_socket_routes(urls[0].host, urls[0].port or 5432)
    STAGE[0] = "settings"
    from app.config.settings import get_settings
    from app.trade_evidence import native_current58_reporting_v1 as leases
    from app.trade_evidence import native_notion_delivery_source_v55 as source
    from app.trade_evidence import outbox

    settings = get_settings()
    leases.require_retrospective60_reporting_settings_v1(settings, delivery=True)
    _need(not settings.notion_outbox_token_file)
    root = Path(settings.notion_outbox_root)
    report_id = os.environ["CTCC_RETROSPECTIVE60_REPORT_ID"]
    spool_id = os.environ["CTCC_RETROSPECTIVE60_SPOOL_SHA256"]
    view = outbox.validate_outbox_view(outbox.read_job(root, report_id))
    _need(view.status == "queued" and view.head.attempts == 0)
    STAGE[0] = "committed_source"
    permit = await source.acquire_retrospective60_notion_delivery_source_v1(
        root=root,
        report_id=report_id,
        expected_envelope_sha256=view.envelope.envelope_sha256,
    )
    try:
        source.require_prepared_native_notion_source_v55(
            permit, root=root, report_ids=(report_id,)
        )
        state = source._state(permit)
        proof = json.loads(state["proof_json"])
        _need(
            proof["database_head"] == "0060"
            and proof["spool_id"] == spool_id
            and proof["envelope_sha256"] == view.envelope.envelope_sha256
            and state["metadata"][0][8] != state["metadata"][1][8]
            and permit.execution_authority is False
            and not leases._LEASES
            and not leases._UNKNOWN
            and not source._ISSUING
        )
        proof_sha = state["proof_sha256"]
    finally:
        permit.close()
    STAGE[0] = "retired"
    _need(not source._CAPS and not source._UNKNOWN and not denied_socket[0])
    after = outbox.validate_outbox_view(outbox.read_job(root, report_id))
    _need(after.envelope == view.envelope and after.head == view.head)
    return {
        "status": "PASS",
        "database_head": "0060",
        "source_manifest_sha256": expected,
        "notion_projection_proof_sha256": proof_sha,
        "report_spool_sha256": spool_id,
        "notion_source_distinct_committed_readbacks": 2,
        "postgres_socket_routes_only": True,
        "queued_journal_unchanged": True,
        "notion_writes": 0,
        "order_writes": 0,
        "execution_authority": False,
    }


def main():
    try:
        result = asyncio.run(_check())
    except Exception as error:  # noqa: BLE001 -- bounded stage only, no private data.
        from app.trade_evidence.native_notion_delivery_source_v55 import (
            NativeNotionSourceUnavailable,
        )

        result = {
            "status": "FAIL",
            "failed_stage": STAGE[0],
            "failed_source_phase": (
                error.stage
                if type(error) is NativeNotionSourceUnavailable
                else "guard_or_child_assertion"
            ),
            "notion_writes": 0,
            "order_writes": 0,
        }
    print(json.dumps(result, sort_keys=True))
    return int(result["status"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
