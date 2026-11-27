"""Actual isolated PostgreSQL 0059 closure and 0060 DATA-only reporting."""

from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from traceback import walk_tb

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text

from app.config.settings import Settings
from app.core.native_role_identity_0056_v2 import (
    observe_restricted_role_identity_0056_v2,
)
from app.database.repositories import native_closed_reporting_0056_v1 as projection
from app.database.repositories import native_postsubmit_v1 as journal
from app.database.repositories import native_retrospective_oco_v59 as closure
from app.database.repositories import native_retrospective_reporting_v60 as reporting
from app.database.repositories.demo_control import DemoControlRepository
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_retrospective_report_schema_v60 as schema
from app.domain.source_primitives import sha
from app.trade_evidence import outbox
from app.trade_qualification.demo_control import ControlScope
from scripts.current0060_migration_pin import successor_migration_config_v1
from tests.integration.test_native_original_oco_public_0058_pg import (
    _actual59_demo_lab as _actual59_demo_lab,  # noqa: PLC0414 -- exact TLS fixture registration.
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _marked_retrospective,
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _template as _template,  # noqa: PLC0414 -- exact synthetic fixture registration.
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]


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


def _upgrade60(connection):
    script = ScriptDirectory.from_config(successor_migration_config_v1(ROOT))
    assert MigrationContext.configure(connection).get_current_heads() == ("0059",)
    context = MigrationContext.configure(
        connection, opts={"fn": lambda heads, _: script._upgrade_revs("0060", heads)}
    )
    with Operations.context(context), context.begin_transaction():
        context.run_migrations()
    assert MigrationContext.configure(connection).get_current_heads() == ("0060",)


async def _diagnose_eligibility_refusal(session, arguments):
    """Locate a natural refusal using an anonymous replay against the same test rows."""
    assert all(
        type(value) is str
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
        for value in arguments.values()
    )
    body = schema.PREDICATE_SQL.split("$ctcc$")[1]
    declarations = "\n".join(
        f"  {name} text := '{arguments[key]}';"
        for name, key in (
            ("oid", "oid"),
            ("rid", "rid"),
            ("report_sha", "report"),
            ("policy_sha", "policy"),
        )
    )
    setting = "ctcc.retrospective_report_probe"
    lines = []
    for number, line in enumerate(body.splitlines(), 1):
        if "RETURN false;" in line:
            special = "EXCEPTION WHEN" in line
            diagnostic = (
                """||SQLSTATE||','||
                    coalesce(substring(probe_message FROM 'column reference "([a-z_][a-z0-9_]{0,63})" is ambiguous'),'')||','||
                    coalesce(substring(probe_context FROM 'inline_code_block line ([0-9]+)'),'')"""
                if special
                else "||'00000,,'"
            )
            stacked = (
                "GET STACKED DIAGNOSTICS probe_message=MESSAGE_TEXT, probe_context=PG_EXCEPTION_CONTEXT; "
                if special
                else ""
            )
            line = line.replace(
                "RETURN false;",
                stacked
                + f"PERFORM set_config('{setting}','{number},'{diagnostic},true); RETURN;",
            )
        if "RETURN true;" in line:
            line = line.replace("RETURN true;", "RETURN;")
        lines.append(line)
    argument_bound_body = "\n".join(lines).replace(
        "DECLARE\n",
        f"DECLARE\n{declarations}\n  probe_message text; probe_context text;\n",
        1,
    )
    await session.execute(
        text("DO $ctcc_probe$" + argument_bound_body + "$ctcc_probe$;")
    )
    identity = await session.scalar(text(f"SELECT current_setting('{setting}',true)"))
    location, code, column, statement = (identity or "").split(",")
    assert location.isascii() and location.isdecimal()
    assert code.isascii() and code.isalnum() and len(code) == 5
    assert not column or (column.isascii() and column.isidentifier())
    assert not statement or (statement.isascii() and statement.isdecimal())
    sites = f"app/domain/native_retrospective_report_schema_v60.py:{location}"
    if statement:
        sites += f" app/domain/native_retrospective_report_schema_v60.py:{statement}"
    pytest.fail(
        f"predicate line with SQLSTATE {code} AMBIGUOUS_COLUMN {column or 'none'} {sites}",
        pytrace=False,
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
                SELECT s.spool_id, s.report_bytes, s.xmin::text, p.envelope_sha256,
                       p.xmin::text
                FROM public.qualification_report_spool s
                LEFT JOIN public.qualification_report_projection_receipts p USING (spool_id)
                WHERE s.reservation_id=:id
            """),
                {"id": requested},
            )
        ).one_or_none()
    return rows, final, report


async def test_actual0060_replays_spools_and_projects_one_retrospective_report(
    monkeypatch, _actual59_demo_lab, _template, tmp_path
):
    owner, selected, names = _actual59_demo_lab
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
    stop = await DemoControlRepository(
        selected.writer_factory, clock=lambda: datetime.now(UTC)
    ).latch_stop(scope, command_id=sha(b"declared reporting-only migration stop"))
    assert stop.state.emergency_stop is True and stop.state.arm_request_id is None
    old_rows, old_final, old_spool = await _evidence_snapshot(
        selected, settled.reservation_id
    )
    assert old_spool is None
    profile = profiles.from_head("0060")
    async with owner.begin() as connection:
        await connection.run_sync(_upgrade60)
        access = text("""
            SELECT pg_catalog.has_function_privilege(:login,
                'public.qualification_native_retrospective_report_eligible_v60(text,text,text,text)',
                'EXECUTE')
        """)
        for name in names:
            assert await connection.scalar(access, {"login": name}) is False
        plan = profiles.grant_plan(profile, names)
        assert len(plan) == 46 and plan[:-1] == profiles.grant_plan(
            profiles.DB0059, names
        )
        assert plan[-1].target == f"{schema.FUNCTION}({schema.FUNCTION_IDENTITY})"
        await connection.exec_driver_sql(plan[-1].sql())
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
    append = reporting._append_report_outcome

    async def check_ready(session, scope, previous, document):
        row = await append(session, scope, previous, document)
        if document["version"] == schema.READY_VERSION:
            arguments = {
                "oid": row.outcome_id,
                "rid": row.reservation_id,
                "report": document["report_sha256"],
                "policy": document["policy_sha256"],
            }
            if await session.scalar(reporting._ELIGIBLE, arguments) is not True:
                await _diagnose_eligibility_refusal(session, arguments)
        return row

    monkeypatch.setattr(reporting, "_append_report_outcome", check_ready)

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
    assert forensic.xmin == ready.xmin == saved.xmin and ready.xmin != old_rows[-1].xmin
    assert first[0].spool_id == saved.spool_id
    assert sha(saved.report_bytes) == first[0].report_sha256
    assert first[1].projection_receipt_envelope_sha256 == saved.envelope_sha256
    view = outbox.read_job(root, history.target.request.origin.candidate.report_id)
    assert view.envelope.envelope_sha256 == saved.envelope_sha256
    assert await cycle() == first
    assert await _evidence_snapshot(selected, settled.reservation_id) == (
        rows,
        final,
        saved,
    )
