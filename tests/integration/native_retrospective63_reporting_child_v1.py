"""Check actual stopped DB0063/0064 Notion source without any provider request."""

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
TRACE_SOURCES = frozenset(
    {
        "app/core/native_locked_demo_control_0056_v1.py",
        "app/core/native_writer_observation_0056_v1.py",
        "app/database/repositories/native_closed_reporting_0056_v1.py",
        "app/database/repositories/native_current58_notion_projection_v1.py",
        "app/database/repositories/native_stopped_demo_local_observation_0062_v1.py",
        "app/domain/collector_current_0056_inherited_catalog_v1.py",
        "app/trade_evidence/native_notion_delivery_source_v55.py",
    }
)
TRACE_ERRORS = frozenset(
    {
        "AssertionError",
        "AttributeError",
        "CancelledError",
        "Current58NotionProjectionRefused",
        "Current0055CatalogError",
        "DBAPIError",
        "NativeLockedDemoControl0056Error",
        "NativeNotionSourceUnavailable",
        "NativeTerminalReport0056Error",
        "NativeWriter0056ObservationError",
        "OperationalError",
        "ProgrammingError",
        "StoppedDemoLocalObservation0062Refused",
        "TimeoutError",
        "TypeError",
        "ValueError",
    }
)
TRACE_SQLSTATES = frozenset({"42501", "42703", "42883", "42P01", "55P03", "57014"})


def _need(condition):
    if condition is not True:
        raise ValueError("retrospective63_reporting_child_refused")


def _stopped_failure_trace(error):
    """Expose only fixed source locations and error categories from the test."""
    trace = []
    seen = set()
    root_prefix = ROOT.as_posix() + "/"
    while error is not None and id(error) not in seen and len(trace) < 8:
        seen.add(id(error))
        name = type(error).__name__
        expired = getattr(error, "expired_clock", None)
        reason = None
        if (
            name == "NativeNotionSourceUnavailable"
            and type(expired) is str
            and expired in ("utc", "monotonic")
        ):
            reason = f"expired_{expired}"
        frames = []
        current = error.__traceback__
        while current is not None:
            path = current.tb_frame.f_code.co_filename.replace("\\", "/")
            relative = path.removeprefix(root_prefix)
            if path.startswith(root_prefix) and relative in TRACE_SOURCES:
                frames.append((relative, current.tb_lineno))
                if (
                    relative
                    == "app/database/repositories/native_stopped_demo_local_observation_0062_v1.py"
                    and current.tb_frame.f_code.co_name == "_shared_stop"
                ):
                    reason = "shared_stop"
            current = current.tb_next
        sqlstate = getattr(error, "sqlstate", None)
        trace.append(
            {
                "type": name if name in TRACE_ERRORS else "other",
                "frames": frames[-8:],
                "reason": reason,
                "sqlstate": sqlstate
                if type(sqlstate) is str and sqlstate in TRACE_SQLSTATES
                else None,
            }
        )
        error = error.__cause__ or error.__context__
    return trace


async def _check():
    _need(os.environ.get("CTCC_RETROSPECTIVE63_HERMETIC_CHILD") == "1")
    head = os.environ["CTCC_RETROSPECTIVE63_EXPECT_HEAD"]
    refusal = os.environ["CTCC_RETROSPECTIVE63_EXPECT_SOURCE_REFUSAL"]
    status = {
        ("0063", "lineage"): "EXPECTED_LINEAGE_REFUSAL",
        ("0064", "stopped_control"): "EXPECTED_STOP_REFUSAL",
        ("0064", ""): "PASS",
    }[(head, refusal)]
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
    if head == "0063":
        leases.require_retrospective63_reporting_settings_v1(settings, delivery=True)
        acquire = source.acquire_retrospective63_notion_delivery_source_v1
    else:
        acquire = source.acquire_retrospective64_notion_delivery_source_v1
    _need(not settings.notion_outbox_token_file)
    root = Path(settings.notion_outbox_root)
    report_id = os.environ["CTCC_RETROSPECTIVE63_REPORT_ID"]
    spool_id = os.environ["CTCC_RETROSPECTIVE63_SPOOL_SHA256"]
    view = outbox.validate_outbox_view(outbox.read_job(root, report_id))
    _need(view.status == "queued" and view.head.attempts == 0)
    STAGE[0] = "committed_source"
    try:
        permit = await acquire(
            root=root,
            report_id=report_id,
            expected_envelope_sha256=view.envelope.envelope_sha256,
        )
    except source.NativeNotionSourceUnavailable as error:
        if not refusal or error.stage != refusal:
            raise
        if refusal == "stopped_control" and not any(
            item["reason"] == "shared_stop" for item in _stopped_failure_trace(error)
        ):
            raise
        STAGE[0] = (
            "refused_lineage" if refusal == "lineage" else "refused_stopped_control"
        )
        _need(not leases._LEASES and not leases._UNKNOWN and not source._CAPS)
        _need(not source._ISSUING and not source._UNKNOWN and not denied_socket[0])
        after = outbox.validate_outbox_view(outbox.read_job(root, report_id))
        _need(after.envelope == view.envelope and after.head == view.head)
        return {
            "status": status,
            "failed_source_phase": refusal,
            "database_head": head,
            "queued_journal_unchanged": True,
            "notion_writes": 0,
            "order_writes": 0,
            "execution_authority": False,
        }
    try:
        _need(not refusal)
        source.require_prepared_native_notion_source_v55(
            permit, root=root, report_ids=(report_id,)
        )
        state = source._state(permit)
        proof = json.loads(state["proof_json"])
        _need(
            proof["schema_version"] == "ctcc.native_historical_notion_projection.v3"
            and proof["database_head"] == head
            and proof["spool_id"] == spool_id
            and proof["envelope_sha256"] == view.envelope.envelope_sha256
            and re.fullmatch(r"[a-f0-9]{64}", proof["stopped_control_sha256"])
            is not None
            and state["metadata"][0][8] != state["metadata"][1][8]
            and permit.execution_authority is False
            and not leases._LEASES
            and not leases._UNKNOWN
            and not source._ISSUING
        )
        proof_sha = state["proof_sha256"]
        stop_sha = proof["stopped_control_sha256"]
    finally:
        permit.close()
    STAGE[0] = "retired"
    _need(not source._CAPS and not source._UNKNOWN and not denied_socket[0])
    after = outbox.validate_outbox_view(outbox.read_job(root, report_id))
    _need(after.envelope == view.envelope and after.head == view.head)
    return {
        "status": "PASS",
        "database_head": head,
        "proof_schema": proof["schema_version"],
        "source_manifest_sha256": expected,
        "notion_projection_proof_sha256": proof_sha,
        "stopped_control_sha256": stop_sha,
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
    except Exception as error:  # noqa: BLE001 -- only fixed phase; no route or SQL text.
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
        if (
            result["failed_source_phase"] == "stopped_control"
            and os.environ.get("CTCC_RETROSPECTIVE63_EXPECT_HEAD") == "0064"
        ):
            result["stopped_failure_trace"] = _stopped_failure_trace(error)
    print(json.dumps(result, sort_keys=True))
    return int(
        result["status"]
        not in ("PASS", "EXPECTED_LINEAGE_REFUSAL", "EXPECTED_STOP_REFUSAL")
    )


if __name__ == "__main__":
    raise SystemExit(main())
