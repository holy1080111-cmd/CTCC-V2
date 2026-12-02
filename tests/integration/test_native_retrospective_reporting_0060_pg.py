"""Actual isolated PostgreSQL 0059 closure, 0060 owner and DATA-only reporting."""

import asyncio
import json
import os
import shutil
import sys
import tarfile
from contextlib import contextmanager
from dataclasses import asdict, replace
from pathlib import Path
from traceback import walk_tb

import pytest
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
from app.domain import native_retrospective_report_schema_v60 as schema
from app.domain.source_primitives import canonical, sha
from app.trade_evidence import outbox
from app.trade_qualification.demo_control import ControlScope
from scripts import current0056_fitted_catalog_measurement_v1 as runner_inputs
from scripts import current0058_hermetic_contract_v1 as runner_contract
from scripts import native_owner_upgrade_0060_v1 as owner60
from tests.integration.test_native_original_oco_public_0058_pg import (
    _actual59_demo_lab as _actual59_demo_lab,  # noqa: PLC0414 -- exact TLS fixture registration.
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _marked_retrospective,
    _stop_retained_owner59_fixture,
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _template as _template,  # noqa: PLC0414 -- exact synthetic fixture registration.
)
from tests.unit.test_trade_evidence_notion_adapter import destination

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]
_RUNNER_ARCHIVE = Path("/ctcc-admitted-test-source.tar")
_NATIVE_ARCHIVE = Path("/run/reviewed-subject.tar")


@contextmanager
def _sanitized_local_failure():
    """Retain source locations through redacted production refusals in this TLS lab."""
    try:
        yield
    except Exception as error:  # noqa: BLE001 -- copy only staged source locations.
        locations = []
        seen = set()
        while error is not None and id(error) not in seen and len(seen) < 8:
            seen.add(id(error))
            for frame, line in walk_tb(error.__traceback__):
                path = Path(frame.f_code.co_filename)
                if path.is_relative_to(ROOT):
                    locations.append(f"{path.relative_to(ROOT).as_posix()}:{line}")
            error = error.__cause__ or error.__context__
        pytest.fail(
            "isolated report refusal through " + " ".join(locations[-16:]),
            pytrace=False,
        )


async def _reviewed_source_archive(private):
    contract = None
    if _RUNNER_ARCHIVE.exists() or _RUNNER_ARCHIVE.is_symlink():
        assert not (_NATIVE_ARCHIVE.exists() or _NATIVE_ARCHIVE.is_symlink())
        identity, files, source_map = runner_inputs._read_hermetic_inputs()
        contract = runner_contract.source_identity(identity, files, source_map)
        archive = _RUNNER_ARCHIVE
        assert archive.is_file()
    elif _NATIVE_ARCHIVE.exists() or _NATIVE_ARCHIVE.is_symlink():
        archive = _NATIVE_ARCHIVE
        assert archive.is_file()
    else:
        git = shutil.which("git")
        if git is None or not (ROOT / ".git").exists():
            pytest.skip("exact Git source archive required for DB0060 owner acceptance")
        archive = private / "reviewed-subject.tar"
        proc = await asyncio.create_subprocess_exec(
            git,
            "-C",
            str(ROOT),
            "-c",
            "core.autocrlf=false",
            "archive",
            "--format=tar",
            f"--output={archive}",
            "HEAD",
        )
        assert await proc.wait() == 0
    assert not archive.is_symlink()
    archive_sha256 = sha(archive.read_bytes())
    if contract is not None:
        assert archive_sha256 == contract["archive_sha256"]
        assert (
            sha((ROOT / "MANIFEST.sha256").read_bytes()) == contract["manifest_sha256"]
        )
    with tarfile.open(archive, mode="r:") as reviewed:
        commit = reviewed.pax_headers["comment"]
        tree = owner60.owner_tools.old.archive_checks.archive_tree(reviewed)
    if contract is not None:
        assert (commit, tree) == (contract["commit"], contract["tree"])
    return archive, commit, tree, archive_sha256


async def _owner_pins(owner, names, private):
    archive, commit, tree, archive_sha256 = await _reviewed_source_archive(private)
    async with owner.connect() as connection, connection.begin():
        for sql in owner60.owner_tools.old._READBACK_SETTINGS:
            await connection.exec_driver_sql(sql)
        actual = tuple((await connection.execute(owner60.route._PROFILE_SQL)).one())
        role_oids = tuple(
            [
                await connection.scalar(
                    text(
                        "SELECT oid::bigint FROM pg_catalog.pg_roles WHERE rolname=:name"
                    ),
                    {"name": name},
                )
                for name in names
            ]
        )
    host = owner.url.host
    assert actual[2].startswith("ctcc_demo59_") and owner.url.password is None
    assert actual[7] is True and actual[9:11] == ("on", "0059")
    digest = sha((ROOT / "MANIFEST.sha256").read_bytes())
    return (
        owner60.OwnerProfileUpgrade0060PinsV1(
            commit,
            tree,
            archive_sha256,
            owner60.route.OwnerRoutePinsV1(
                digest,
                os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256"],
                sha(actual[11].encode("ascii")),
                host,
                owner.url.port or 5432,
                actual[2],
                actual[0],
                actual[5],
                actual[4],
                "0059",
            ),
            names,
            role_oids,
        ),
        archive,
    )


def _private_fixture_file(path, value):
    with os.fdopen(
        os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
    ) as stream:
        stream.write(value)


async def _owner_cli(owner, selected, pins, archive, private, *, label, execute=False):
    urls = tuple(
        factory.kw["bind"].url
        for factory in (
            selected.writer_factory,
            selected.custody_factory,
            selected.frame_reader_factory,
        )
    )
    assert all(url.password is None and not url.query for url in urls)
    asserting_route = (
        "import runpy\n"
        "from tests.integration.native_current58_reporting_child_v1 "
        "import restrict_socket_routes\n"
        f"restrict_socket_routes({pins.route.host!r}, {pins.route.port!r})\n"
        "runpy.run_module('scripts.native_owner_upgrade_0060_v1', run_name='__main__')"
    )
    dsn_file = private / f"{label}.owner-dsn"
    # The disposable fixture's pg_hba uses trust. The actual production owner
    # parser requires a password-shaped input without printing any route data.
    dsn = owner.url.set(password="declared-trust-only-fixture").render_as_string(
        hide_password=False
    )
    _private_fixture_file(dsn_file, dsn.encode("ascii"))
    pins_file = private / f"{label}.pins.json"
    pins_bytes = canonical({"schema": owner60.PINS_SCHEMA, **asdict(pins)})
    _private_fixture_file(pins_file, pins_bytes)
    ca_file = os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_FILE"]
    args = (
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
        args += "--execute", "--confirmation", owner60.CONFIRMATION
    env = {
        **{name.upper(): "false" for name in _MUST_BE_FALSE},
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "PYTHONPATH": str(ROOT),
        "PYTHONDONTWRITEBYTECODE": "1",
        "ENVIRONMENT": "production",
        "TRADING_MODE": "paper",
        "WEB_CONCURRENCY": "1",
        "API_TOKEN": sha(b"declared-owner60-reporting-fixture"),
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
        asserting_route,
        *args,
        cwd=str(private),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(110):
            stdout, stderr = await proc.communicate()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    if stderr or not 0 < len(stdout) <= 8192:
        pytest.fail(
            "isolated owner subprocess failed before its private receipt", pytrace=False
        )
    document = json.loads(stdout)
    return proc.returncode, document


async def _owner_catalog(owner):
    async with owner.connect() as connection:
        return tuple(
            (
                await connection.execute(
                    text("""
            SELECT m.version_num, m.xmin::text, f.oid::bigint, f.xmin::text, f.proacl::text
            FROM public.alembic_version m LEFT JOIN pg_catalog.pg_proc f
              ON f.oid=pg_catalog.to_regprocedure(:signature)
        """),
                    {
                        "signature": f"public.{schema.FUNCTION}({schema.FUNCTION_IDENTITY})"
                    },
                )
            ).one()
        )


async def _evidence_snapshot(selected, requested):
    async with selected.writer_factory() as session, session.begin():
        rows = (
            await session.execute(
                text("""
                SELECT outcome_id, capture_json, outcome_json, xmin::text
                FROM public.qualification_submission_outcomes
                WHERE reservation_id=:id ORDER BY sequence
            """),
                {"id": requested},
            )
        ).all()
        final = (
            await session.execute(
                text("""
                SELECT r.state, r.state_revision, t.reason_code, t.evidence_json,
                       r.xmin::text, t.xmin::text
                FROM public.qualification_reservations r
                JOIN public.qualification_reservation_transitions t
                  ON t.reservation_id=r.reservation_id AND t.state_revision=4
                WHERE r.reservation_id=:id
            """),
                {"id": requested},
            )
        ).one()
        report = (
            await session.execute(
                text("""
                SELECT s.spool_id, s.report_bytes, s.xmin::text AS spool_xmin,
                       p.envelope_sha256, p.xmin::text AS projection_xmin
                FROM public.qualification_report_spool s
                LEFT JOIN public.qualification_report_projection_receipts p USING (spool_id)
                WHERE s.reservation_id=:id
            """),
                {"id": requested},
            )
        ).one_or_none()
    return rows, final, report


async def _check_configured_sources(selected, root, spool_id, report_id):
    private = root.parent
    target = private / "declared_synthetic_destination.json"
    destination_bytes = destination().model_dump_json(round_trip=True).encode()
    target.write_bytes(destination_bytes)
    target.chmod(0o600)
    urls = tuple(
        factory.kw["bind"].url
        for factory in (
            selected.writer_factory,
            selected.custody_factory,
            selected.frame_reader_factory,
        )
    )
    assert all(url.password is None and not url.query for url in urls)
    expected = sha((ROOT / "MANIFEST.sha256").read_bytes())
    env = {
        **{name.upper(): "false" for name in _MUST_BE_FALSE},
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "PYTHONPATH": str(ROOT),
        "PYTHONDONTWRITEBYTECODE": "1",
        "ENVIRONMENT": "production",
        "TRADING_MODE": "paper",
        "WEB_CONCURRENCY": "1",
        "API_TOKEN": sha(b"declared-retrospective60-reporting-fixture"),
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
        "CTCC_RETROSPECTIVE60_HERMETIC_CHILD": "1",
        "CTCC_EXPECTED_REPORTING_MANIFEST_SHA256": expected,
        "CTCC_RETROSPECTIVE60_SPOOL_SHA256": spool_id,
        "CTCC_RETROSPECTIVE60_REPORT_ID": report_id,
    }

    async def run():
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            "tests.integration.native_retrospective60_reporting_child_v1",
            cwd=str(private),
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
        assert len(stdout) <= 8192
        result = json.loads(stdout.strip())
        assert proc.returncode == 0 and result["status"] == "PASS", result
        assert stderr == b""
        assert result["database_head"] == "0060"
        assert result["source_manifest_sha256"] == expected
        assert result["report_spool_sha256"] == spool_id
        assert result["notion_source_distinct_committed_readbacks"] == 2
        assert (
            result["postgres_socket_routes_only"]
            is result["queued_journal_unchanged"]
            is True
        )
        assert result["notion_writes"] == result["order_writes"] == 0
        assert result["execution_authority"] is False
        return result

    assert await run() == await run()


async def test_actual0060_replays_spools_and_projects_one_retrospective_report(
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
    old_catalog = await _owner_catalog(owner)
    assert old_catalog[0] == "0059" and old_catalog[2:] == (None, None, None)
    expected_refusal = (
        1,
        {
            "status": "REFUSED",
            "code": "owner_profile_0060_refused",
            "stage": "STOPPED_CATALOG",
        },
    )
    assert (
        await _owner_cli(
            owner, selected, pins, archive, private_owner, label="unprepared"
        )
        == expected_refusal
    )
    assert await _owner_catalog(owner) == old_catalog
    await _stop_retained_owner59_fixture(owner, selected, scope)
    old_rows, old_final, old_spool = await _evidence_snapshot(
        selected, settled.reservation_id
    )
    assert old_spool is None
    wrong = replace(
        pins, route=replace(pins.route, database_oid=pins.route.database_oid + 1)
    )
    assert (
        await _owner_cli(
            owner, selected, wrong, archive, private_owner, label="wrong-owner-pin"
        )
        == expected_refusal
    )
    status, dry = await _owner_cli(
        owner, selected, pins, archive, private_owner, label="readonly-preflight"
    )
    assert status == 0 and dry["status"] == "DRY_RUN_PASS", dry
    assert dry["database_head_before"] == dry["database_head_after"] == "0059"
    assert (
        dry["grants_executed"] == 0 and dry["restricted_grant_statements_after"] == 45
    )
    assert dry["commit_provenance_verified"] is dry["ddl_rehearsal_executed"] is False
    assert await _owner_catalog(owner) == old_catalog
    assert await _evidence_snapshot(selected, settled.reservation_id) == (
        old_rows,
        old_final,
        None,
    )

    status, installed = await _owner_cli(
        owner,
        selected,
        pins,
        archive,
        private_owner,
        label="confirmed-upgrade",
        execute=True,
    )
    assert status == 0 and installed["status"] == "PASS", installed
    assert installed["database_head_before"] == "0059"
    assert installed["database_head_after"] == "0060"
    assert installed["grants_executed"] == 1
    assert installed["restricted_grant_statements_after"] == 46
    assert (
        installed["commit_provenance_verified"]
        is installed["ddl_rehearsal_executed"]
        is True
    )
    assert installed["preserved_rows_sha256"] == dry["preserved_rows_sha256"]
    assert installed["role_before_sha256"] == dry["role_before_sha256"]
    current_catalog = await _owner_catalog(owner)
    assert current_catalog[0] == "0060" and current_catalog[1] != old_catalog[1]
    assert all(value is not None for value in current_catalog[2:])

    new_pins = replace(
        pins,
        route=replace(pins.route, database_head="0060"),
        installed_catalog_sha256=installed["installed_catalog_sha256"],
    )
    status, readback = await _owner_cli(
        owner, selected, new_pins, archive, private_owner, label="installed-readback"
    )
    assert status == 0 and readback["status"] == "ALREADY_INSTALLED_READBACK_PASS", (
        readback
    )
    assert readback["database_head_before"] == readback["database_head_after"] == "0060"
    assert readback["grants_executed"] == 0
    assert readback["installed_catalog_sha256"] == installed["installed_catalog_sha256"]
    assert readback["role_before_sha256"] == installed["role_after_sha256"]
    for receipt in (dry, installed, readback):
        assert receipt["source_manifest_sha256"] == pins.route.source_manifest_sha256
        assert receipt["source_commit"] == pins.source_commit
        assert receipt["source_tree"] == pins.source_tree
        assert receipt["source_archive_sha256"] == pins.source_archive_sha256
        assert receipt["execution_authority"] is receipt["startup_admission"] is False
        assert (
            receipt["venue_requests"]
            == receipt["order_writes"]
            == receipt["notion_writes"]
            == 0
        )
    assert await _owner_catalog(owner) == current_catalog
    assert await _evidence_snapshot(selected, settled.reservation_id) == (
        old_rows,
        old_final,
        None,
    )

    profile = profiles.from_head("0060")
    async with owner.connect() as connection:
        access = text("""
            SELECT pg_catalog.has_function_privilege(:login,
                'public.qualification_native_retrospective_report_eligible_v60(text,text,text,text)',
                'EXECUTE')
        """)
        plan = profiles.grant_plan(profile, names)
        assert len(plan) == 46 and plan[:-1] == profiles.grant_plan(
            profiles.DB0059, names
        )
        assert plan[-1].target == f"{schema.FUNCTION}({schema.FUNCTION_IDENTITY})"
        assert await connection.scalar(access, {"login": names[0]}) is True
        for name in names[1:]:
            assert await connection.scalar(access, {"login": name}) is False

    with _sanitized_local_failure():
        roles = await observe_restricted_role_identity_0056_v2(
            selected, source=ROOT, profile=profile
        )
    assert roles.execution_authority is roles.startup_admission is False
    root = tmp_path / "private-report-outbox"
    root.mkdir(mode=0o700)
    settings = Settings(
        _env_file=None, submission_outbox_enabled=True, submission_outbox_root=str(root)
    )
    monkeypatch.setattr(reporting, "get_settings", lambda: settings)
    monkeypatch.setattr(projection, "get_settings", lambda: settings)

    async def cycle():
        spool = await reporting.persist_retrospective_report_v60(
            selected, expected_roles=roles, reservation_id=settled.reservation_id
        )
        projected = await projection._project_terminal_report_0056_v1(
            selected,
            spool_id=spool.spool_id,
            root=root,
            queue_namespace=settings.submission_outbox_queue_namespace,
            expected_roles=roles,
        )
        assert spool.execution_authority is spool.order_retry_authority is False
        assert projected.local_outbox_verified is True
        assert projected.delivery_authority is projected.execution_authority is False
        assert projected.database_head == "0060"
        return spool, projected

    with _sanitized_local_failure():
        first = await cycle()
    rows, final, saved = await _evidence_snapshot(selected, settled.reservation_id)
    assert rows[:-2] == old_rows and final == old_final
    forensic, ready = rows[-2:]
    assert forensic.xmin == ready.xmin == saved.spool_xmin
    assert ready.xmin != old_rows[-1].xmin
    assert saved.projection_xmin not in (None, saved.spool_xmin)
    assert first[0].spool_id == saved.spool_id
    assert sha(saved.report_bytes) == first[0].report_sha256
    assert first[1].projection_receipt_envelope_sha256 == saved.envelope_sha256
    view = outbox.read_job(root, history.target.request.origin.candidate.report_id)
    assert view.envelope.envelope_sha256 == saved.envelope_sha256
    with _sanitized_local_failure():
        assert await cycle() == first
    await _check_configured_sources(
        selected,
        root,
        saved.spool_id,
        history.target.request.origin.candidate.report_id,
    )
    assert await _evidence_snapshot(selected, settled.reservation_id) == (
        rows,
        final,
        saved,
    )
