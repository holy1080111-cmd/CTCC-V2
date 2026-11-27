"""Actual public58 reporting SQL, with explicitly synthetic raw/cleanup ingress.

The test DTOs never attest to actual exchange/SDK cleanup or mint a report
owner. Public migration, exact restricted TLS roles and all SQL guards remain
on. Local collection is not PostgreSQL or venue acceptance.
"""

import asyncio
import hashlib
import json
import os
import re
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError

from app.core import native_manual_demo_lifespan_0056_v1 as manual
from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.models.submission_reporting import QualificationReportSpool as Spool
from app.database.repositories import native_closed_reporting_0056_v1 as writer
from app.database.repositories import native_closed_reporting_v55 as shared
from app.database.repositories import (
    native_protective_reporting_owner_v58 as protective_writer,
)
from app.database.repositories.submission_reporting import spool_identity
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_report_schema_v58 as schema
from app.domain.source_primitives import canonical, decode, sha
from app.trade_evidence.outbox import OutboxPolicy
from app.trade_evidence.submission_reporting import policy_record
from app.trade_qualification import (
    native_postsubmit_reconciliation_v1 as reconciliation,
)
from tests.integration.native_public_protective_0058_fixture_v1 import (
    prepare_public_reservation,
    prepare_public_source,
    wait_until,
)
from tests.integration.test_native_demo_profile_0058_pg import (
    _actual58_demo_lab as _actual58_demo_lab,  # noqa: PLC0414
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _guards,
)
from tests.integration.test_native_original_oco_public_0058_pg import (
    _template as _template,  # noqa: PLC0414
)
from tests.unit.native_function_primitive_fixture_v1 import foreign_primitive_v1
from tests.unit.test_trade_evidence_notion_adapter import destination

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]
_XACT_ID = text("SELECT pg_current_xact_id()::text")


def _utc_ns(value):
    return int(value.timestamp()) * 1_000_000_000 + value.microsecond * 1000


def _declared_synthetic_retirement(journal, terminal, closed, roles):
    """SQL fixture DATA, never an observation of real SDK/socket retirement."""
    started = max(datetime.now(UTC), closed.at, terminal[-1][1].eof_at)
    end = started + timedelta(milliseconds=1)
    mono = time.monotonic_ns()
    reads = []
    for role, page in (("identity_selector", terminal[0][1]), *terminal):
        reads.append(
            {
                "role": role,
                "path": page.path,
                "parameters": list(page.parameters),
                "body_sha256": sha(page.raw_body),
                "request_signature_sha256": page.request_signature_sha256,
                "read_session_id": page.read_session_id,
                "closed_observation": [
                    "ctcc.native_socket_closed_observation.v1",
                    _utc_ns(started) + 1,
                    mono + 1,
                    -1,
                    "native_callback_tail_and_sdk_pool_closed",
                ],
            }
        )
    target = journal.target
    return {
        "version": "ctcc.native_original_oco_read_resources_retired.v1",
        "reservation_id": target.reservation_id,
        "closure_outcome_id": closed.closure,
        "request_sha256": sha(target.request_json.encode()),
        "intent_sha256": journal.intent.sha256,
        "forensics_outcome_id": closed.forensic_id,
        "forensics_sha256": sha(closed.report.receipt_json),
        "manifest_outcome_id": closed.manifest,
        "read_only_purpose": True,
        "original_selection_retired": True,
        "started_at": started.isoformat(),
        "completed_at": end.isoformat(),
        "started_monotonic_ns": mono,
        "completed_monotonic_ns": mono + 1_000_000,
        "started_utc_ns": _utc_ns(started),
        "completed_utc_ns": _utc_ns(end),
        "original_role_route_sha256": roles.role_route_sha256,
        "original_server_incarnation_sha256": roles.server_incarnation_sha256,
        "closed_gets": reads,
        "retired_pools": [
            {
                "role": role,
                "kind": "sqlalchemy.pool.NullPool",
                "original_pool_sha256": sha((role + "-synthetic-before").encode()),
                "retired_pool_sha256": sha((role + "-synthetic-after").encode()),
            }
            for role in ("frame_reader", "custody")
        ],
        "execution_authority": False,
        "order_retry_authority": False,
    }


async def _records(journal, terminal, closed, roles, *, foreign=False):
    receipt = _declared_synthetic_retirement(journal, terminal, closed, roles)
    await wait_until(datetime.fromisoformat(receipt["completed_at"]))
    target = journal.target
    _, policy_json, policy_sha = policy_record(OutboxPolicy())
    async with journal.selected.writer_factory() as session, session.begin():
        cleanup, _ = await journal.append(
            session,
            {
                "version": schema.CLEANUP_VERSION,
                "reservation_id": target.reservation_id,
                "request_sha256": sha(target.request_json.encode()),
                "intent_sha256": journal.intent.sha256,
                "closure_outcome_id": closed.closure,
                "closure_receipt_sha256": sha(closed.assessment.receipt_json),
                "forensics_outcome_id": "0" * 64 if foreign else closed.forensic_id,
                "forensics_sha256": sha(closed.report.receipt_json),
                "manifest_outcome_id": closed.manifest,
                "cleanup_receipt_json": canonical(receipt).decode(),
                "cleanup_receipt_sha256": sha(canonical(receipt)),
                "read_resources_retired": True,
            },
            status="acknowledged",
        )
        ready, at = await journal.append(
            session,
            {
                "version": schema.READY_VERSION,
                "reservation_id": target.reservation_id,
                "request_sha256": sha(target.request_json.encode()),
                "intent_sha256": journal.intent.sha256,
                "closure_outcome_id": closed.closure,
                "cleanup_outcome_id": cleanup,
                "forensics_outcome_id": closed.forensic_id,
                "report_sha256": sha(closed.report.receipt_json),
                "policy_sha256": policy_sha,
                "report_policy_version": schema.REPORT_POLICY_VERSION,
                "report_policy_sha256": schema.REPORT_POLICY_SHA256,
            },
            status="acknowledged",
        )
        xid = await session.scalar(text("SELECT pg_current_xact_id()::text"))
    return {
        "outcome_id": ready,
        "reservation_id": target.reservation_id,
        "report_id": target.request.origin.candidate.report_id,
        "report_bytes": closed.report.receipt_json,
        "report_sha256": sha(closed.report.receipt_json),
        "policy_json": policy_json,
        "policy_sha256": policy_sha,
        "queue_namespace": "synthetic_original_oco",
        "eligible": True,
        "created_at": at,
    }, xid


async def _prepared(monkeypatch, lab, template):
    owner, selected, _ = lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    _, item, recorded, issued, plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, template
    )
    journal, _ = await prepare_public_reservation(
        selected, item, recorded, issued, plan, template
    )
    original, terminal, hold = await journal.seed_hold(recorded)
    closed = await journal.close(original, terminal, hold, retain_forensics=True)
    return owner, selected, before, roles, journal, terminal, closed


async def _spool_from_declared_retired_data(selected, roles, journal, closed, cleanup):
    """Only the retired-owner intake and registry live in a foreign DATA namespace."""
    factory, engine, names, routes = writer._factory_pins(selected)
    route = writer.locked._direct_tls_route(engine)
    async with (
        factory() as session,
        session.begin(),
        writer._verified_terminal_writer(
            session, engine, roles, names, route, profile=profiles.DB0058
        ),
    ):
        closure_json = await session.scalar(
            text(
                "SELECT capture_json FROM public.qualification_submission_outcomes "
                "WHERE reservation_id=:rid AND outcome_id=:oid"
            ),
            {"rid": journal.target.reservation_id, "oid": closed.closure},
        )
    assert decode(closure_json.encode())["forensics_outcome_id"] == closed.forensic_id
    value = {
        "phase": "RETIRED",
        "target": SimpleNamespace(
            request=journal.target.request,
            request_json=journal.target.request_json,
            reservation_id=journal.target.reservation_id,
            intent=journal.intent,
        ),
        "report": closed.report,
        "namespace": "synthetic_original_oco",
        "cleanup": cleanup,
        "closure_json": closure_json,
        "result": SimpleNamespace(outcome_id=closed.closure),
        "forensic_id": closed.forensic_id,
        "current_manifest_id": closed.manifest,
        "selected": selected,
        "factory": factory,
        "engine": engine,
        "names": names,
        "routes": routes,
        "route": route,
        "roles": roles,
        "task": asyncio.current_task(),
        "loop": asyncio.get_running_loop(),
        "pid": os.getpid(),
        "thread": threading.get_ident(),
        "guard": {},
    }
    protective_writer.guard.save_native_guard_v1(
        value["guard"], reconciliation._NATIVE_GUARD
    )
    capsule, fixture_key = object(), object()
    registry = {capsule: value}
    xids = []

    def declared_retired(actual, *, key):
        assert actual is capsule and key is fixture_key
        return registry[actual]

    @asynccontextmanager
    async def observe_writer(actual):
        assert actual is value
        async with protective_writer._writer(actual) as (session, scope):
            yield session, scope
            xids.append(await session.scalar(_XACT_ID))

    persist = foreign_primitive_v1(
        protective_writer.persist_retired_protective_report_v58,
        {"_record": declared_retired, "_WRITERS": registry, "_writer": observe_writer},
    )
    observed = await persist(capsule, key=fixture_key)
    assert not registry
    assert len(xids) == len(set(xids)) == 2
    assert observed.status == "durable_pending_projection"
    assert observed.execution_authority is observed.order_retry_authority is False
    return observed, tuple(xids)


async def _read_report_rows(selected, roles, journal, result):
    """Read committed row versions after the stock writer's separate replay."""
    factory, engine, names, _ = writer._factory_pins(selected)
    route = writer.locked._direct_tls_route(engine)
    async with (
        factory() as session,
        session.begin(),
        writer._verified_terminal_writer(
            session, engine, roles, names, route, profile=profiles.DB0058
        ),
    ):
        current = await session.get(Spool, result.spool_id)
        ready, view, policy = await shared._replay_native_terminal_spool(
            session, current
        )
        assert ready.outcome_id == current.outcome_id
        assert view.report_id == journal.target.request.origin.candidate.report_id
        assert policy == OutboxPolicy()
        params = {"rid": journal.target.reservation_id}
        outcomes = tuple(
            (
                await session.execute(
                    text(
                        "SELECT outcome_id, capture_json::jsonb->>'version', xmin::text "
                        "FROM public.qualification_submission_outcomes "
                        "WHERE reservation_id=:rid ORDER BY sequence"
                    ),
                    params,
                )
            ).all()
        )
        assert all(
            version != "ctcc.native_controlled_close_intent.v1"
            for _, version, _ in outcomes
        )
        spool = (
            await session.execute(
                text(
                    "SELECT spool_id, outcome_id, report_bytes, report_sha256, "
                    "policy_json, policy_sha256, queue_namespace, created_at, xmin::text "
                    "FROM public.qualification_report_spool WHERE reservation_id=:rid"
                ),
                params,
            )
        ).one()
        assert spool.spool_id == result.spool_id
        assert spool.report_sha256 == result.report_sha256
        assert spool.queue_namespace == result.queue_namespace
        read_xid = await session.scalar(_XACT_ID)
    return current, outcomes, spool, read_xid


async def test_actual0058_original_oco_report_spool_replays_without_own_close_intent(
    monkeypatch, _actual58_demo_lab, _template, tmp_path
):
    owner, selected, before, roles, journal, terminal, closed = await _prepared(
        monkeypatch, _actual58_demo_lab, _template
    )
    async with selected.writer_factory() as session, session.begin():
        # Execute the actual PostgreSQL ARE engine, including the historic
        # >255 bound edge. The1..300 digit policy itself stays unchanged.
        for raw, numerator, denominator in (
            ("0", True, False),
            ("-1", True, False),
            ("+1", False, False),
            ("9" * 255, True, True),
            ("9" * 256, True, True),
            ("9" * 300, True, True),
            ("-" + "9" * 300, True, False),
            ("9" * 301, False, False),
        ):
            numeric = (
                await session.execute(
                    text("SELECT :raw ~ :numerator, :raw ~ :denominator"),
                    {
                        "raw": raw,
                        "numerator": schema.METRIC_NUMERATOR_REGEX,
                        "denominator": schema.METRIC_DENOMINATOR_REGEX,
                    },
                )
            ).one()
            assert tuple(numeric) == (numerator, denominator)
    cleanup = _declared_synthetic_retirement(journal, terminal, closed, roles)
    await wait_until(datetime.fromisoformat(cleanup["completed_at"]))
    result, (write_xid, stock_read_xid) = await _spool_from_declared_retired_data(
        selected, roles, journal, closed, cleanup
    )
    spool, outcomes, spool_log, read_xid = await _read_report_rows(
        selected, roles, journal, result
    )
    # PostgreSQL row headers hold 32-bit XIDs; the current transaction reports
    # its epoch-extended xid8 as text. These observations are from a fresh lab.
    write_xmin = str(int(write_xid) % (2**32))
    assert spool_log[-1] == write_xmin
    by_id = {outcome_id: xmin for outcome_id, _, xmin in outcomes}
    assert by_id[closed.closure] == str(int(closed.write_xid) % (2**32))
    assert by_id[closed.closure] != write_xmin
    assert [
        (version, xmin)
        for _, version, xmin in outcomes
        if version in (schema.CLEANUP_VERSION, schema.READY_VERSION)
    ] == [(schema.CLEANUP_VERSION, write_xmin), (schema.READY_VERSION, write_xmin)]
    assert len({write_xid, stock_read_xid, read_xid, closed.write_xid}) == 4
    assert spool_log.report_bytes == closed.report.receipt_json

    repeated, repeat_xids = await _spool_from_declared_retired_data(
        selected, roles, journal, closed, cleanup
    )
    assert repeated == result
    _, repeated_outcomes, repeated_spool, repeated_read_xid = await _read_report_rows(
        selected, roles, journal, repeated
    )
    assert repeated_outcomes == outcomes
    assert repeated_spool == spool_log
    assert (
        len(
            {
                write_xid,
                stock_read_xid,
                read_xid,
                closed.write_xid,
                *repeat_xids,
                repeated_read_xid,
            }
        )
        == 7
    )
    # A fresh configured process builds its own three TLS engines. No product
    # factory/guard/catalog is patched and no external Notion request is sent.
    await _configured_reporting_child(selected, spool, tmp_path)
    assert await _guards(owner) == before


async def _configured_reporting_child(selected, spool, tmp_path):
    private = tmp_path / "current58_reporting"
    private.mkdir(mode=0o700)
    root = private / "outbox"
    root.mkdir(mode=0o700)
    destination_file = private / "declared_synthetic_destination.json"
    destination_bytes = destination().model_dump_json(round_trip=True).encode()
    destination_file.write_bytes(destination_bytes)
    destination_file.chmod(0o600)
    urls = tuple(
        factory.kw["bind"].url
        for factory in (
            selected.writer_factory,
            selected.custody_factory,
            selected.frame_reader_factory,
        )
    )
    assert all(url.password is None and not url.query for url in urls)
    expected = hashlib.sha256((ROOT / "MANIFEST.sha256").read_bytes()).hexdigest()
    env = {
        **{name.upper(): "false" for name in manual._DISABLED},
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "PYTHONPATH": str(ROOT),
        "PYTHONDONTWRITEBYTECODE": "1",
        "ENVIRONMENT": "production",
        "TRADING_MODE": "okx_demo",
        "WEB_CONCURRENCY": "1",
        "API_TOKEN": hashlib.sha256(b"declared-current58-reporting-only").hexdigest(),
        "CTCC_NATIVE_DEMO_MANUAL_LIFESPAN_0056_V1": "true",
        "OKX_DEMO_ENABLED": "true",
        "OKX_DEMO_ALLOW_ORDER_WRITES": "false",
        "OKX_DEMO_AUTO_EXECUTION": "false",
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
        "SUBMISSION_OUTBOX_QUEUE_NAMESPACE": spool.queue_namespace,
        "NOTION_OUTBOX_ENABLED": "true",
        "NOTION_OUTBOX_ROOT": str(root),
        "NOTION_OUTBOX_DESTINATION_FILE": str(destination_file),
        "NOTION_OUTBOX_DESTINATION_SHA256": hashlib.sha256(
            destination_bytes
        ).hexdigest(),
        "CTCC_CURRENT58_REPORTING_HERMETIC_CHILD": "1",
        "CTCC_EXPECTED_REPORTING_MANIFEST_SHA256": expected,
        "CTCC_CURRENT58_REPORTING_SPOOL_SHA256": spool.spool_id,
        "CTCC_CURRENT58_REPORTING_REPORT_ID": spool.report_id,
    }

    async def run_child(phase):
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            "tests.integration.native_current58_reporting_child_v1",
            cwd=str(private),
            env={**env, "CTCC_CURRENT58_REPORTING_PHASE": phase},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            async with asyncio.timeout(240):
                stdout, stderr = await process.communicate()
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert len(stdout) <= 8192
        result = json.loads(stdout.strip())
        assert process.returncode == 0 and result["status"] == "PASS", result
        if phase == "restart":
            assert stderr.splitlines() in (
                [],
                [
                    b"submission_outbox_pending code=submission_outbox_projection_audit_in_progress"
                ],
            )
        else:
            assert stderr == b""
        assert result["phase"] == phase
        assert result["existing_projection_audited"] is (phase == "restart")
        assert result["database_head"] == "0058"
        assert result["source_manifest_sha256"] == expected
        assert result["report_spool_sha256"] == spool.spool_id
        assert result["independent_role_tls_engines"] == 3
        assert result["projection_and_local_pair_readback"] is True
        assert result["notion_source_distinct_committed_readbacks"] == 2
        assert result["postgres_socket_routes_only"] is True
        assert result["notion_writes"] == result["order_writes"] == 0
        assert result["execution_authority"] is False
        return process.pid, result

    def local_pair_identity():
        paths = (
            root / f"{spool.report_id}.json",
            root / f"{spool.report_id}.state" / "00000001.json",
        )
        return tuple(
            (item.st_dev, item.st_ino, item.st_size, item.st_mtime_ns, item.st_ctime_ns)
            for item in (path.stat(follow_symlinks=False) for path in paths)
        )

    first_pid, first = await run_child("project")
    original_pair = local_pair_identity()
    second_pid, second = await run_child("restart")
    assert second_pid != first_pid
    assert local_pair_identity() == original_pair
    for name in (
        "database_role_identity_sha256",
        "database_server_incarnation_sha256",
        "envelope_sha256",
        "queued_journal_head_sha256",
        "notion_projection_proof_sha256",
    ):
        assert re.fullmatch(r"[a-f0-9]{64}", first[name])
        assert second[name] == first[name]


async def _diagnose_original_report_predicate(owner, values):
    """Owner-only rollback probe; never changes the native function or proof.

    A distinct ungranted function makes false exits report a fixed rule index.
    Its result supplies diagnostics only. No row, guard, native body, profile
    or accepted evidence is modified, and the entire DDL transaction rolls back.
    """
    sql = _diagnostic_report_sql()
    async with owner.connect() as connection:
        transaction = await connection.begin()
        try:
            installed = await connection.scalar(
                text(
                    "SELECT encode(sha256(convert_to(prosrc,'UTF8')),'hex') FROM pg_catalog.pg_proc WHERE oid='public.qualification_native_report_eligible_v55(text,text,text,text)'::regprocedure"
                )
            )
            assert installed == schema.ELIGIBLE_BODY_SHA256
            await connection.exec_driver_sql(sql)
            await connection.exec_driver_sql(
                "REVOKE ALL ON FUNCTION public.ctcc_original_oco_report_probe_v58(text,text,text,text) FROM PUBLIC"
            )
            try:
                await connection.execute(
                    text(
                        "SELECT public.ctcc_original_oco_report_probe_v58(:oid,:rid,:report,:policy)"
                    ),
                    {
                        "oid": values["outcome_id"],
                        "rid": values["reservation_id"],
                        "report": values["report_sha256"],
                        "policy": values["policy_sha256"],
                    },
                )
            except DBAPIError as error:
                message = str(error.orig)
                marker = re.search(r"native_original_oco_report_rule_[0-9]{3}", message)
                code = getattr(error.orig, "sqlstate", None) or getattr(
                    error.orig, "pgcode", None
                )
                code = (
                    code
                    if type(code) is str and re.fullmatch(r"[A-Z0-9]{5}", code)
                    else "UNKNOWN"
                )
                context = str(
                    getattr(getattr(error.orig, "__cause__", None), "context", "")
                )
                line = re.search(
                    r"ctcc_original_oco_report_probe_v58[^\n]*?line ([0-9]+)", context
                )
                fixed = (
                    marker.group(0)
                    if marker
                    else "native_original_oco_report_sqlstate_"
                    + code
                    + ("_line_" + line.group(1) if line else "")
                )
                raise AssertionError(fixed) from None
        finally:
            await transaction.rollback()


def _diagnostic_report_sql():
    """Static copied-body diagnostics; the installed predicate stays untouched."""
    original = (
        "CREATE OR REPLACE FUNCTION public.qualification_native_report_eligible_v55("
    )
    assert schema.ELIGIBLE_SQL.count(original) == 1
    sql = schema.ELIGIBLE_SQL.replace(
        original, "CREATE FUNCTION public.ctcc_original_oco_report_probe_v58(", 1
    )
    sql, count = re.subn(
        r"EXCEPTION\s+WHEN\s+OTHERS\s+THEN\s+RETURN false;",
        "EXCEPTION WHEN OTHERS THEN RAISE;",
        sql,
    )
    assert count == 1
    index = 0

    def refusal(_match):
        nonlocal index
        index += 1
        return (
            "RAISE EXCEPTION 'native_original_oco_report_rule_"
            + str(index).zfill(3)
            + "';"
        )

    sql = re.sub(r"RETURN false;", refusal, sql)
    assert 1 <= index <= 256
    return sql


async def test_actual0058_original_oco_reporting_guard_refuses_foreign_forensics(
    monkeypatch, _actual58_demo_lab, _template
):
    owner, selected, before, roles, journal, terminal, closed = await _prepared(
        monkeypatch, _actual58_demo_lab, _template
    )
    with pytest.raises(DBAPIError, match="submission_outcome_binding_denied"):
        await _records(journal, terminal, closed, roles, foreign=True)
    async with selected.writer_factory() as session, session.begin():
        assert (
            await session.scalar(
                select(Spool.spool_id).where(
                    Spool.reservation_id == journal.target.reservation_id
                )
            )
            is None
        )
        assert (
            await session.scalar(
                text(
                    "SELECT state FROM public.qualification_reservations WHERE reservation_id=:rid"
                ),
                {"rid": journal.target.reservation_id},
            )
            == "reconciled_flat"
        )
    assert await _guards(owner) == before


async def test_actual0058_original_oco_report_policy_refuses_rehashed_changed_analysis(
    monkeypatch, _actual58_demo_lab, _template
):
    owner, selected, before, roles, journal, terminal, closed = await _prepared(
        monkeypatch, _actual58_demo_lab, _template
    )
    values, _ = await _records(journal, terminal, closed, roles)
    changed = decode(values["report_bytes"], 140000)
    changed["analysis"]["metrics_complete"] = True
    values.update(
        report_bytes=canonical(changed), report_sha256=sha(canonical(changed))
    )
    spool = Spool(
        spool_id=spool_identity(
            values["outcome_id"],
            values["report_sha256"],
            values["policy_sha256"],
            values["queue_namespace"],
        ),
        **values,
    )
    async with selected.writer_factory() as session, session.begin():
        assert (
            await session.scalar(
                text(
                    "SELECT public.qualification_native_report_eligible_v55(:oid,:rid,:report,:policy)"
                ),
                {
                    "oid": values["outcome_id"],
                    "rid": values["reservation_id"],
                    "report": values["report_sha256"],
                    "policy": values["policy_sha256"],
                },
            )
            is False
        )
        async with session.begin_nested() as savepoint:
            session.add(spool)
            with pytest.raises(DBAPIError, match="native_terminal_spool_denied"):
                await session.flush()
            await savepoint.rollback()
        assert (
            await session.scalar(
                select(Spool.spool_id).where(
                    Spool.reservation_id == journal.target.reservation_id
                )
            )
            is None
        )
    assert await _guards(owner) == before
