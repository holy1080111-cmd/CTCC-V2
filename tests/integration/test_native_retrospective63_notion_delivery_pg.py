"""Actual disposable DB0060→0064 report retention and stopped source issuance."""

import asyncio
import json
import os
import re
import sys
from dataclasses import asdict, replace
from pathlib import Path

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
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
from app.domain import native_retained_report_schema_v64 as schema64
from app.domain.source_primitives import canonical, sha
from app.trade_evidence import outbox
from app.trade_qualification.demo_control import ControlScope
from scripts import current0064_migration_pin
from scripts import native_owner_upgrade_0061_v1 as owner61
from scripts import native_owner_upgrade_0063_v1 as owner63
from scripts import native_owner_upgrade_0064_v1 as owner64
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
    _private_fixture_file,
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


async def _stopped_owner_cli(
    owner, selected, pins, archive, private, *, module, label, execute
):
    """Actual reviewed owner CLI in a fresh private fixture process."""
    assert module in (owner61, owner63, owner64)
    urls = tuple(
        factory.kw["bind"].url
        for factory in (
            selected.writer_factory,
            selected.custody_factory,
            selected.frame_reader_factory,
        )
    )
    assert all(url.password is None and not url.query for url in urls)
    entry = {
        owner61: "scripts.native_owner_upgrade_0061_v1",
        owner63: "scripts.native_owner_upgrade_0063_v1",
        owner64: "scripts.native_owner_upgrade_0064_v1",
    }[module]
    route = (
        "import runpy\n"
        "from tests.integration.native_current58_reporting_child_v1 "
        "import restrict_socket_routes\n"
        f"restrict_socket_routes({pins.route.host!r}, {pins.route.port!r})\n"
        f"runpy.run_module({entry!r}, run_name='__main__')"
    )
    dsn_file = private / f"{label}.owner-dsn"
    dsn = owner.url.set(password="declared-trust-only-fixture").render_as_string(
        hide_password=False
    )
    _private_fixture_file(dsn_file, dsn.encode("ascii"))
    pins_file = private / f"{label}.pins.json"
    pins_bytes = canonical({"schema": module.PINS_SCHEMA, **asdict(pins)})
    _private_fixture_file(pins_file, pins_bytes)
    ca_file = os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_FILE"]
    argv = (
        "--reviewed-pins-file",
        str(pins_file),
        "--reviewed-pins-sha256",
        sha(pins_bytes),
        "--owner-dsn-file",
        str(dsn_file),
        "--ca-file",
        ca_file,
        "--source-archive-file",
        str(archive),
    )
    if execute:
        argv += "--execute", "--confirmation", module.CONFIRMATION
    env = {
        **{name.upper(): "false" for name in _MUST_BE_FALSE},
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "PYTHONPATH": str(ROOT),
        "PYTHONDONTWRITEBYTECODE": "1",
        "ENVIRONMENT": "production",
        "TRADING_MODE": "paper",
        "WEB_CONCURRENCY": "1",
        "API_TOKEN": sha(b"declared-owner63-reporting-fixture"),
        "OKX_DEMO_ENABLED": "false",
        "DATABASE_URL": urls[0].render_as_string(hide_password=False),
        "OKX_DEMO_NATIVE_CUSTODY_DATABASE_URL": urls[1].render_as_string(
            hide_password=False
        ),
        "OKX_DEMO_NATIVE_FRAME_READER_DATABASE_URL": urls[2].render_as_string(
            hide_password=False
        ),
        "CTCC_NATIVE_PG_TLS_CA_FILE": ca_file,
        "CTCC_NATIVE_PG_TLS_CA_SHA256": pins.route.ca_sha256,
    }
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-B",
        "-c",
        route,
        *argv,
        cwd=str(private),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(180):
            stdout, stderr = await proc.communicate()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    if stderr or not 0 < len(stdout) <= 8192:
        pytest.fail("isolated stopped owner CLI lacked a safe receipt", pytrace=False)
    return proc.returncode, json.loads(stdout)


async def _source_child(selected, root, spool_id, report_id, *, head, refusal=""):
    expected_status = {
        ("0063", "lineage"): "EXPECTED_LINEAGE_REFUSAL",
        ("0064", "stopped_control"): "EXPECTED_STOP_REFUSAL",
        ("0064", ""): "PASS",
    }[(head, refusal)]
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
        "CTCC_RETROSPECTIVE63_EXPECT_HEAD": head,
        "CTCC_RETROSPECTIVE63_EXPECT_SOURCE_REFUSAL": refusal,
        "CTCC_EXPECTED_REPORTING_MANIFEST_SHA256": expected,
        "CTCC_RETROSPECTIVE63_SPOOL_SHA256": spool_id,
        "CTCC_RETROSPECTIVE63_REPORT_ID": report_id,
    }
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-B",
        "-X",
        "faulthandler",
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
    if stderr or not 0 < len(stdout) <= 8192:
        pytest.fail(
            f"Reporting child evidence missing or invalid: head={head} "
            f"expected_refusal={refusal or 'none'} exit_code={proc.returncode} "
            f"stdout_bytes={len(stdout)} stderr_bytes={len(stderr)} "
            f"python_fatal_error={b'Fatal Python error:' in stderr}",
            pytrace=False,
        )
    result = json.loads(stdout)
    if (
        proc.returncode != 0
        and head in ("0063", "0064")
        and result.get("failed_source_phase") == "stopped_control"
        and type(result.get("stopped_failure_trace")) is list
    ):
        pytest.fail(
            f"Reporting stopped-control trace: head={head} expected_refusal={refusal or 'none'} "
            + json.dumps(result["stopped_failure_trace"], separators=(",", ":")),
            pytrace=False,
        )
    assert proc.returncode == 0, result
    assert result["status"] == expected_status, result
    assert result["database_head"] == head
    assert result["queued_journal_unchanged"] is True
    assert result["notion_writes"] == result["order_writes"] == 0
    assert result["execution_authority"] is False
    if not refusal:
        assert result["source_manifest_sha256"] == expected
        assert result["proof_schema"] == "ctcc.native_historical_notion_projection.v3"
        assert result["report_spool_sha256"] == spool_id
        assert result["notion_source_distinct_committed_readbacks"] == 2
        assert result["postgres_socket_routes_only"] is True
        assert re.fullmatch(r"[a-f0-9]{64}", result["stopped_control_sha256"])
    else:
        assert result["failed_source_phase"] == refusal
    return result


async def _assert_report64_catalog(owner, selected, pins, *, head):
    async with owner.begin() as connection:
        assert await connection.scalar(
            text("SELECT array_agg(version_num::text) FROM public.alembic_version")
        ) == [head]
        rows = await connection.scalar(text(schema64.CATALOG_SQL))
        if head == "0063":
            assert rows == []
            return
        assert head == "0064"
        schema64.observe_catalog(
            rows, owner=pins.route.owner_oid, writer=pins.role_oids[0]
        )
    sql = text("""
        SELECT pg_catalog.has_function_privilege(CAST(:report AS text), 'EXECUTE'),
               pg_catalog.has_function_privilege(CAST(:legacy AS text), 'EXECUTE')
    """)
    for index, factory in enumerate(
        (
            selected.writer_factory,
            selected.custody_factory,
            selected.frame_reader_factory,
        )
    ):
        async with factory() as session, session.begin():
            actual = (
                await session.execute(
                    sql,
                    {
                        "report": schema64.REPORT_SIGNATURE,
                        "legacy": schema64.LEGACY_SIGNATURE,
                    },
                )
            ).one()
        expected = index == 0
        assert tuple(actual) == (expected, expected)


async def test_retained_v60_report_delivers_only_from_stopped_actual_db0063(
    monkeypatch, _actual59_demo_lab, _template, tmp_path
):
    """Keep the DB0063 roster node and exercise retained delivery only at DB0064."""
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

    async def assert_retained():
        assert (
            _retained_row_digests(
                *await _evidence_snapshot(selected, settled.reservation_id)
            )
            == before_rows
        )
        assert _outbox_digests(root, report_id) == before_outbox

    pins61 = owner61.OwnerProfileUpgrade0061PinsV1(
        pins.source_commit,
        pins.source_tree,
        pins.source_archive_sha256,
        replace(pins.route, database_head="0060"),
        pins.role_names,
        pins.role_oids,
    )
    status61, upgraded61 = await _stopped_owner_cli(
        owner,
        selected,
        pins61,
        archive,
        private_owner,
        module=owner61,
        label="retained-report-owner61",
        execute=True,
    )
    assert status61 == 0 and upgraded61["status"] == "PASS", upgraded61
    assert upgraded61["database_head_after"] == "0061"
    await assert_retained()

    pins63 = owner63.OwnerProfileUpgrade0063PinsV1(
        pins.source_commit,
        pins.source_tree,
        pins.source_archive_sha256,
        replace(pins.route, database_head="0061"),
        pins.role_names,
        pins.role_oids,
    )
    dry_code, dry = await _stopped_owner_cli(
        owner,
        selected,
        pins63,
        archive,
        private_owner,
        module=owner63,
        label="retained-report-owner63-dry",
        execute=False,
    )
    assert dry_code == 0 and dry["status"] == "DRY_RUN_PASS", dry
    assert dry["database_head_before"] == dry["database_head_after"] == "0061"
    assert _outbox_digests(root, report_id) == before_outbox
    status63, upgraded63 = await _stopped_owner_cli(
        owner,
        selected,
        pins63,
        archive,
        private_owner,
        module=owner63,
        label="retained-report-owner63-execute",
        execute=True,
    )
    assert status63 == 0 and upgraded63["status"] == "PASS", upgraded63
    assert upgraded63["database_head_after"] == "0063"
    assert upgraded63["restricted_grant_statements_after"] == 47
    assert upgraded63["commit_provenance_verified"] is True
    assert upgraded63["execution_authority"] is False
    pins63_installed = replace(
        pins63,
        route=replace(pins63.route, database_head="0063"),
        installed_catalog_sha256=upgraded63["installed_catalog_sha256"],
    )
    read_code, readback = await _stopped_owner_cli(
        owner,
        selected,
        pins63_installed,
        archive,
        private_owner,
        module=owner63,
        label="retained-report-owner63-readback",
        execute=False,
    )
    assert read_code == 0 and readback["status"] == "ALREADY_INSTALLED_READBACK_PASS"
    roles63 = await observe_restricted_role_identity_0056_v2(
        selected, source=ROOT, profile=profiles.DB0063
    )
    assert roles63.execution_authority is roles63.startup_admission is False
    await assert_retained()
    await _source_child(
        selected, root, spool.spool_id, report_id, head="0063", refusal="lineage"
    )
    await assert_retained()

    graph = ScriptDirectory.from_config(
        current0064_migration_pin.successor_migration_config_v1(ROOT)
    )

    def downgrade_retained_report(connection):
        migration = MigrationContext.configure(
            connection,
            opts={"fn": lambda heads, _: graph._downgrade_revs("0063", heads)},
        )
        assert migration.get_current_heads() == ("0064",)
        with Operations.context(migration), migration.begin_transaction():
            migration.run_migrations()
        assert migration.get_current_heads() == ("0063",)

    pins64 = owner64.OwnerProfileUpgrade0064PinsV1(
        pins63_installed.source_commit,
        pins63_installed.source_tree,
        pins63_installed.source_archive_sha256,
        pins63_installed.route,
        pins63_installed.role_names,
        pins63_installed.role_oids,
    )
    code64, installed64 = await _stopped_owner_cli(
        owner,
        selected,
        pins64,
        archive,
        private_owner,
        module=owner64,
        label="retained-report-owner64-execute",
        execute=True,
    )
    assert code64 == 0 and installed64["status"] == "PASS", installed64
    assert installed64["database_head_before"] == "0063"
    assert installed64["database_head_after"] == "0064"
    assert installed64["restricted_grant_statements_after"] == 49
    assert installed64["commit_provenance_verified"] is True
    assert installed64["execution_authority"] is False
    await _assert_report64_catalog(owner, selected, pins63, head="0064")
    await assert_retained()
    async with owner.begin() as connection:
        await connection.run_sync(downgrade_retained_report)
    await _assert_report64_catalog(owner, selected, pins63, head="0063")
    await _source_child(
        selected, root, spool.spool_id, report_id, head="0063", refusal="lineage"
    )
    await assert_retained()
    async with owner.begin() as connection:
        await connection.run_sync(owner61._migrate_to, graph, "0063", "0064")
    await _assert_report64_catalog(owner, selected, pins63, head="0064")
    await assert_retained()

    first = await _source_child(selected, root, spool.spool_id, report_id, head="0064")
    second = await _source_child(selected, root, spool.spool_id, report_id, head="0064")
    assert first["stopped_control_sha256"] == second["stopped_control_sha256"]
    assert (
        first["notion_projection_proof_sha256"]
        == second["notion_projection_proof_sha256"]
    )
    await assert_retained()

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
    await _source_child(
        selected,
        root,
        spool.spool_id,
        report_id,
        head="0064",
        refusal="stopped_control",
    )
    await assert_retained()
