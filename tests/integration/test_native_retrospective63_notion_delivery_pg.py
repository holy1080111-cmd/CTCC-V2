"""Actual disposable DB0060→0063 report retention and stopped source issuance."""

import asyncio
import json
import os
import re
import sys
from pathlib import Path

import pytest
from alembic.script import ScriptDirectory
from sqlalchemy import text

from app.config.settings import Settings
from app.core.native_only_lifespan import _MUST_BE_FALSE
from app.core.native_role_identity_0056_v2 import (
    observe_restricted_role_identity_0056_v2,
)
from app.database.repositories import native_closed_reporting_0056_v1 as projection
from app.database.repositories import native_postsubmit_v1 as journal
from app.database.repositories import native_retrospective_oco_v59 as closure
from app.database.repositories import native_retrospective_reporting_v60 as reporting
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import sha
from app.trade_evidence import outbox
from app.trade_qualification.demo_control import ControlScope
from scripts import current0063_migration_pin
from scripts import native_owner_upgrade_0061_v1 as owner61
from tests.integration.test_native_original_oco_public_0058_pg import (
    _actual59_demo_lab as _actual59_demo_lab,  # noqa: PLC0414 -- exact TLS fixture.
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _marked_retrospective,
    _stop_retained_owner59_fixture,
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _template as _template,  # noqa: PLC0414 -- synthetic venue fixture.
)
from tests.integration.test_native_retrospective_reporting_0060_pg import (
    _evidence_snapshot,
    _owner_cli,
    _owner_pins,
    _sanitized_local_failure,
)
from tests.unit.test_trade_evidence_notion_adapter import destination

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]


def _retained_row_digests(rows, final, saved):
    """Compare every retained lineage byte without printing account data."""
    assert saved is not None
    return (
        tuple(
            (
                row.outcome_id,
                sha(row.capture_json.encode()),
                sha(row.outcome_json.encode()),
                row.xmin,
            )
            for row in rows
        ),
        (
            final.state,
            final.state_revision,
            final.reason_code,
            sha(final.evidence_json.encode()),
            final[4],
            final[5],
        ),
        (
            saved.spool_id,
            sha(saved.report_bytes),
            saved.spool_xmin,
            saved.envelope_sha256,
            saved.projection_xmin,
        ),
    )


def _outbox_digests(root, report_id):
    view = outbox.validate_outbox_view(outbox.read_job(root, report_id))
    assert view.status == "queued" and view.head.attempts == 0
    event = root / (report_id + ".state") / "00000001.json"
    assert event.is_file() and not event.is_symlink()
    envelope = root / (report_id + ".json")
    assert envelope.is_file() and not envelope.is_symlink()
    return (
        view.envelope.envelope_sha256,
        view.head.event_sha256,
        sha(envelope.read_bytes()),
        sha(event.read_bytes()),
    )


async def _source_child(selected, root, spool_id, report_id, *, invalid_stop):
    urls = tuple(
        factory.kw["bind"].url
        for factory in (
            selected.writer_factory,
            selected.custody_factory,
            selected.frame_reader_factory,
        )
    )
    assert all(url.password is None and not url.query for url in urls)
    target = root.parent / "declared_synthetic_destination63.json"
    if not target.exists():
        target.write_bytes(destination().model_dump_json(round_trip=True).encode())
        target.chmod(0o600)
    destination_bytes = target.read_bytes()
    expected = sha((ROOT / "MANIFEST.sha256").read_bytes())
    env = {
        **{name.upper(): "false" for name in _MUST_BE_FALSE},
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "PYTHONPATH": str(ROOT),
        "PYTHONDONTWRITEBYTECODE": "1",
        "ENVIRONMENT": "production",
        "TRADING_MODE": "paper",
        "WEB_CONCURRENCY": "1",
        "API_TOKEN": sha(b"declared-retrospective63-reporting-fixture"),
        "OKX_DEMO_ENABLED": "false",
        "DATABASE_URL": urls[0].render_as_string(hide_password=False),
        "OKX_DEMO_NATIVE_CUSTODY_DATABASE_URL": urls[1].render_as_string(
            hide_password=False
        ),
        "OKX_DEMO_NATIVE_FRAME_READER_DATABASE_URL": urls[2].render_as_string(
            hide_password=False
        ),
        "CTCC_NATIVE_PG_TLS_CA_FILE": os.environ[
            "CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_FILE"
        ],
        "CTCC_NATIVE_PG_TLS_CA_SHA256": os.environ[
            "CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256"
        ],
        "SUBMISSION_OUTBOX_ENABLED": "true",
        "SUBMISSION_OUTBOX_ROOT": str(root),
        "NOTION_OUTBOX_ENABLED": "true",
        "NOTION_OUTBOX_ROOT": str(root),
        "NOTION_OUTBOX_DESTINATION_FILE": str(target),
        "NOTION_OUTBOX_DESTINATION_SHA256": sha(destination_bytes),
        "CTCC_RETROSPECTIVE63_HERMETIC_CHILD": "1",
        "CTCC_RETROSPECTIVE63_EXPECT_STOP_REFUSAL": "1" if invalid_stop else "0",
        "CTCC_EXPECTED_REPORTING_MANIFEST_SHA256": expected,
        "CTCC_RETROSPECTIVE63_SPOOL_SHA256": spool_id,
        "CTCC_RETROSPECTIVE63_REPORT_ID": report_id,
    }
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-B",
        "-m",
        "tests.integration.native_retrospective63_reporting_child_v1",
        cwd=str(root.parent),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(80):
            stdout, stderr = await proc.communicate()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert stderr == b"" and 0 < len(stdout) <= 8192
    result = json.loads(stdout)
    assert proc.returncode == 0
    assert result["status"] == ("EXPECTED_STOP_REFUSAL" if invalid_stop else "PASS"), (
        result
    )
    assert result["database_head"] == "0063"
    assert result["queued_journal_unchanged"] is True
    assert result["notion_writes"] == result["order_writes"] == 0
    assert result["execution_authority"] is False
    if not invalid_stop:
        assert result["source_manifest_sha256"] == expected
        assert result["report_spool_sha256"] == spool_id
        assert result["notion_source_distinct_committed_readbacks"] == 2
        assert result["postgres_socket_routes_only"] is True
        assert re.fullmatch(r"[a-f0-9]{64}", result["stopped_control_sha256"])
    else:
        assert result["failed_source_phase"] == "stopped_control"
    return result


async def test_retained_v60_report_delivers_only_from_stopped_actual_db0063(
    monkeypatch, _actual59_demo_lab, _template, tmp_path
):
    owner, selected, names = _actual59_demo_lab
    private_owner = tmp_path / "owner-cli-fixture"
    private_owner.mkdir(mode=0o700)
    pins, archive = await _owner_pins(owner, names, private_owner)
    async with _marked_retrospective(monkeypatch, owner, selected, _template) as (
        binding,
        _,
        history,
        _,
    ):
        observed = await journal.record_native_retrospective_oco_data_v1(binding)
        settled = await closure.finish_native_retrospective_oco_v59(binding, observed)
        assert settled.risk_hold_retained is False
        scope = ControlScope("demo", history.target.request.scope.account_id)
    await _stop_retained_owner59_fixture(owner, selected, scope)
    status, installed = await _owner_cli(
        owner,
        selected,
        pins,
        archive,
        private_owner,
        label="confirmed-report63-seed",
        execute=True,
    )
    assert status == 0 and installed["status"] == "PASS", installed
    assert installed["database_head_after"] == "0060"
    roles60 = await observe_restricted_role_identity_0056_v2(
        selected, source=ROOT, profile=profiles.DB0060
    )
    root = tmp_path / "private-report-outbox"
    root.mkdir(mode=0o700)
    settings = Settings(
        _env_file=None, submission_outbox_enabled=True, submission_outbox_root=str(root)
    )
    monkeypatch.setattr(reporting, "get_settings", lambda: settings)
    monkeypatch.setattr(projection, "get_settings", lambda: settings)
    with _sanitized_local_failure():
        spool = await reporting.persist_retrospective_report_v60(
            selected, expected_roles=roles60, reservation_id=settled.reservation_id
        )
        projected = await projection._project_terminal_report_0056_v1(
            selected,
            spool_id=spool.spool_id,
            root=root,
            queue_namespace=settings.submission_outbox_queue_namespace,
            expected_roles=roles60,
        )
    assert projected.database_head == "0060" and projected.local_outbox_verified
    report_id = history.target.request.origin.candidate.report_id
    before_rows = _retained_row_digests(
        *await _evidence_snapshot(selected, settled.reservation_id)
    )
    before_outbox = _outbox_digests(root, report_id)

    graph = ScriptDirectory.from_config(
        current0063_migration_pin.successor_migration_config_v1(ROOT)
    )
    for previous, next_head in (("0060", "0061"), ("0061", "0062"), ("0062", "0063")):
        async with owner.begin() as connection:
            await connection.run_sync(owner61._migrate_to, graph, previous, next_head)
    roles63 = await observe_restricted_role_identity_0056_v2(
        selected, source=ROOT, profile=profiles.DB0063
    )
    assert roles63.execution_authority is roles63.startup_admission is False
    assert (
        _retained_row_digests(
            *await _evidence_snapshot(selected, settled.reservation_id)
        )
        == before_rows
    )
    assert _outbox_digests(root, report_id) == before_outbox

    first = await _source_child(
        selected, root, spool.spool_id, report_id, invalid_stop=False
    )
    second = await _source_child(
        selected, root, spool.spool_id, report_id, invalid_stop=False
    )
    assert first["stopped_control_sha256"] == second["stopped_control_sha256"]
    assert (
        first["notion_projection_proof_sha256"]
        == second["notion_projection_proof_sha256"]
    )
    assert (
        _retained_row_digests(
            *await _evidence_snapshot(selected, settled.reservation_id)
        )
        == before_rows
    )
    assert _outbox_digests(root, report_id) == before_outbox

    # Fault injection only in this disposable lab. The real stored shared
    # latch is changed; the issuer must refuse without changing report rows.
    async with owner.begin() as connection:
        row = (
            await connection.execute(
                text("""
            UPDATE public.demo_automation_state
               SET locked=FALSE,
                   control_revision=control_revision+1,
                   updated_at=pg_catalog.clock_timestamp()
            WHERE id=1 AND locked IS TRUE AND emergency_stop IS TRUE
            RETURNING id
        """)
            )
        ).one()
        assert row.id == 1
    await _source_child(selected, root, spool.spool_id, report_id, invalid_stop=True)
    assert (
        _retained_row_digests(
            *await _evidence_snapshot(selected, settled.reservation_id)
        )
        == before_rows
    )
    assert _outbox_digests(root, report_id) == before_outbox
