"""Opt-in, disposable PostgreSQL and application-process restart acceptance."""

from __future__ import annotations

import asyncio
import json
import os
import re
import socket
import ssl
import sys
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core import native_account_restart_recovery_0056_v1 as restart
from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.repositories.demo_automation import DemoAutomationRepository
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical, decode, sha
from app.trade_qualification import native_leverage_configuration_v1 as actor
from app.trade_qualification.reservations import LedgerScope
from scripts import manifest
from scripts import native_owner_upgrade_0061_v1 as owner61
from tests.integration import test_native_demo_profile_0058_pg as demo
from tests.integration.native_current58_reporting_child_v1 import restrict_socket_routes
from tests.integration.native_db0058_graceful_restart_v1 import (
    _RESTART_REPLY,
    _RESTART_REQUEST,
    _RESTART_SOCKET_ENV,
)
from tests.integration.native_db0058_graceful_restart_v1 import (
    _graceful_restart_socket as _graceful_restart_socket,  # noqa: PLC0414
)
from tests.integration.test_native_demo_profile_0058_pg import (
    _actual58_demo_lab as _actual58_demo_lab,  # noqa: PLC0414
)

ROOT = Path(__file__).resolve().parents[2]
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
_WORKER = """
import sys
sys.path.insert(0, '/run/subject')
from tests.integration.native_demo_configuration_process_restart_0061_pg import _main
raise SystemExit(_main())
"""
_STAGE = "configuration_manifest"
_DB_TEST_ENV = (
    "CTCC_DEVVAL_CUSTODY_TEST_DATABASE_URL",
    "CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_FILE",
    "CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256",
)


@asynccontextmanager
async def _worker_database(database):
    assert re.fullmatch(r"ctcc_demo58_[a-f0-9]{12}", database)
    url, tls = demo._isolated_tls_database_config()
    assert url.host is not None
    port = url.port or 5432
    endpoints = socket.getaddrinfo(url.host, port, type=socket.SOCK_STREAM)
    assert endpoints and {row[4][0] for row in endpoints} == {"127.0.0.1"}
    denied_socket = restrict_socket_routes(url.host, port)
    config = {
        "poolclass": NullPool,
        "connect_args": {"ssl": tls},
        "hide_parameters": True,
    }
    owner = create_async_engine(url.set(database=database), **config)
    nonce = database.removeprefix("ctcc_demo58_")
    engines = tuple(
        create_async_engine(
            url.set(database=database, username=f"ctcc_demo58_{role}_{nonce}"), **config
        )
        for role in ("w", "c", "f")
    )
    factories = tuple(
        async_sessionmaker(engine, autoflush=False, expire_on_commit=False)
        for engine in engines
    )
    try:
        yield owner, ConfiguredNativeDemoFactoriesV2(*factories, *engines[1:])
    finally:
        for engine in (*engines, owner):
            await engine.dispose()
        assert denied_socket == [False]


async def _prepare(owner, selected):
    global _STAGE
    _STAGE = "configuration_role_preflight"
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    _STAGE = "configuration_prepare"
    with pytest.MonkeyPatch.context() as fixture:
        lineage, _ = await demo._flat_configuration_lineage(fixture, owner, selected)
        context, raw, _ = await demo._flat_configuration_context(
            selected, roles, lineage, target=5
        )
        prepared = await demo._prepare_cold_configuration(fixture, context, raw)
        scope = context.source_view.control_state.scope
    assert prepared.attempt_row_json is prepared.result_row_json is None

    _STAGE = "configuration_restart_stop"
    async with selected.writer_factory() as session, session.begin():
        changed, stopped, event = await restart._stop_locked(
            session, selected, roles, scope, profile=profiles.DB0058
        )
        assert changed and stopped.emergency_stop and stopped.arm_request_id is None
    observed = await restart._observe_stop(
        selected, roles, scope, profile=profiles.DB0058
    )
    assert observed.state == stopped and observed.event_sha256 == event
    assert (
        await DemoAutomationRepository(selected.writer_factory).latch_emergency_stop(
            "isolated_configuration_process_exit"
        )
        == 2
    )
    return {
        "prepared_sha256": sha(prepared.intent_row_json),
        "intent_id": sha(raw),
        "uid": scope.account_id,
        "control_event_sha256": event,
        "lease_until": stopped.lease_until.isoformat(),
        "original_expires_at": context.source_view.original_expires_at.isoformat(),
    }


async def _recover(selected, uid, intent_id):
    global _STAGE
    _STAGE = "configuration_cold_role_preflight"
    assert not actor._STATES and not actor._OWNERS and not actor._NO_CHANGE
    scope = LedgerScope(environment="demo", account_id=uid, settlement_currency="USDT")
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0061
    )
    _STAGE = "configuration_cold_reconcile"
    result = await demo.cold.reconcile_expired_prepared_leverage_configuration_0061_v1(
        selected, roles, scope, intent_id
    )
    _STAGE = "configuration_cold_readback"
    observed = await demo.cold.observe_expired_prepared_leverage_configuration_0061_v1(
        selected, roles, scope, intent_id
    )
    assert observed.result_id == result.result_id
    assert result.execution_authority is result.order_retry_authority is False
    with pytest.raises(demo.cold.NativeLeverageColdConfigurationRefused):
        await demo.cold.reconcile_expired_prepared_leverage_configuration_0061_v1(
            selected, roles, scope, intent_id
        )
    return {
        "intent_id": result.intent_id,
        "result_id": result.result_id,
        "classification": result.classification,
        "ledger_revision": result.ledger_revision,
        "control_event_sha256": result.control_event_sha256,
    }


async def _run_worker(request):
    global _STAGE
    assert ROOT == Path("/run/subject")
    expected = request["manifest_sha256"]
    manifest_path = ROOT / "MANIFEST.sha256"
    assert sha(manifest_path.read_bytes()) == expected
    assert manifest.read_manifest(manifest_path) == manifest.build_manifest(ROOT)
    _STAGE = "configuration_fixture_route"
    async with _worker_database(request["database"]) as (owner, selected):
        if request["phase"] == "prepare":
            assert set(request) == {"database", "manifest_sha256", "phase"}
            result = await _prepare(owner, selected)
        else:
            assert request["phase"] == "recover"
            assert set(request) == {
                "database",
                "manifest_sha256",
                "phase",
                "uid",
                "intent_id",
            }
            result = await _recover(selected, request["uid"], request["intent_id"])
    return {
        **result,
        "pid": os.getpid(),
        "phase": request["phase"],
        "manifest_sha256": expected,
        "execution_authority": False,
        "venue_requests": 0,
    }


def _main():
    request = json.loads(sys.stdin.buffer.read(4096))
    try:
        result = asyncio.run(_run_worker(request))
    except Exception as exc:  # noqa: BLE001 -- emit only the closed failure phase and type.
        print(
            canonical(
                {"failed_stage": _STAGE, "failure_type": type(exc).__name__}
            ).decode("ascii")
        )
        return 1
    print(canonical(result).decode("ascii"))
    return 0


async def _child(owner, phase, **inputs):
    request = {
        "database": owner.url.database,
        "manifest_sha256": sha((ROOT / "MANIFEST.sha256").read_bytes()),
        "phase": phase,
        **inputs,
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        "-B",
        "-c",
        _WORKER,
        cwd=str(ROOT),
        env={
            **{name: os.environ[name] for name in _DB_TEST_ENV},
            "PATH": os.defpath,
            "LC_ALL": "C.UTF-8",
            "TZ": "UTC",
        },
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(75):
            out, err = await process.communicate(canonical(request))
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert not err and 0 < len(out) <= 4096
    reply = decode(out.strip())
    assert process.returncode == 0, reply
    assert reply["pid"] == process.pid != os.getpid()
    assert reply["phase"] == phase
    assert reply["manifest_sha256"] == request["manifest_sha256"]
    assert reply["execution_authority"] is False and reply["venue_requests"] == 0
    return reply


async def _snapshot(owner):
    async with owner.begin() as connection:
        await connection.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        )
        await connection.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        process = tuple(
            (
                await connection.execute(
                    text("""
            SELECT pg_catalog.pg_postmaster_start_time(), pg_catalog.pg_backend_pid(),
                   (pg_catalog.pg_control_system()).system_identifier::text,
                   pg_catalog.current_setting('data_directory'), d.oid::bigint,
                   d.datdba::bigint,
                   (SELECT version_num FROM public.alembic_version), s.ssl
              FROM pg_catalog.pg_database d
              JOIN pg_catalog.pg_stat_ssl s ON s.pid=pg_catalog.pg_backend_pid()
             WHERE d.datname=current_database()
        """)
                )
            ).one()
        )
        assert process[3] == "/run/data" and process[6:] == ("0058", True)
        driver = (await connection.get_raw_connection()).driver_connection
        tls = driver._transport.get_extra_info("ssl_object")
        assert isinstance(tls, ssl.SSLObject)
        assert (
            tls.context.check_hostname and tls.context.verify_mode == ssl.CERT_REQUIRED
        )
        assert tls.server_hostname == owner.url.host
        peer = tls.getpeercert(binary_form=True)
        assert peer
        intent, result = await demo._cold_configuration_storage(connection)
        assert result is None and intent["phase"] == "prepared"
        control, event, history = (
            await connection.execute(
                text("""
            SELECT to_jsonb(c)::text, j.event_sha256,
                   ARRAY(SELECT to_jsonb(prior)::text FROM public.demo_control_journal prior
                          WHERE prior.environment=c.environment AND prior.account_id=c.account_id
                          ORDER BY prior.control_revision)
              FROM public.demo_account_controls c JOIN public.demo_control_journal j
                USING (environment, account_id, control_revision)
             WHERE c.emergency_stop AND c.arm_request_id IS NULL AND c.arm_expires_at IS NULL
        """)
            )
        ).one()
        shared = await connection.scalar(
            text("""
            SELECT to_jsonb(s)::text FROM public.demo_automation_state s WHERE id=1
             AND emergency_stop AND locked AND restart_latch_required AND NOT armed
        """)
        )
        assert shared is not None
        ledger = await connection.scalar(
            text("""
            SELECT to_jsonb(s)::text FROM public.qualification_account_scopes s
             WHERE environment='demo' AND settlement_currency='USDT'
               AND account_id=:uid
        """),
            {"uid": intent["account_id"]},
        )
        assert ledger is not None and len(history) >= 2
        return process, sha(peer), intent, control, event, history, shared, ledger


async def _refuse_pending_operational_migration(owner, prepared):
    from scripts import current0062_migration_pin

    graph = ScriptDirectory.from_config(
        current0062_migration_pin.successor_migration_config_v1(ROOT)
    )
    with pytest.raises(ValueError, match="operational62_local_state_unresolved"):
        async with owner.begin() as connection:
            await connection.run_sync(owner61._migrate_to, graph, "0061", "0062")
    async with owner.begin() as connection:
        assert (
            await connection.scalar(
                text("SELECT version_num FROM public.alembic_version")
            )
            == "0061"
        )
        assert await demo._cold_configuration_storage(connection) == (prepared, None)
    return graph


async def _assert_operational_migration_roundtrip(
    owner, selected, graph, stopped, intent, result
):
    from tests.integration import test_native_manual_startup_0056_pg as manual_startup

    async def verify_retained_after_transition(head, *, shared_revision=2):
        async with owner.begin() as connection:
            assert (
                await connection.scalar(
                    text("SELECT version_num FROM public.alembic_version")
                )
                == head
            )
            assert await demo._cold_configuration_storage(connection) == (
                intent,
                result,
            )
            account_control = (
                await connection.execute(
                    text("""
                    SELECT c.control_revision, c.emergency_stop, c.arm_request_id,
                           c.arm_expires_at, s.account_revision, s.ledger_revision,
                           s.claims_json, s.claims_sha256
                    FROM public.demo_account_controls c
                    JOIN public.qualification_account_scopes s USING (environment, account_id)
                    WHERE c.environment='demo' AND c.account_id=:uid AND s.settlement_currency='USDT'
                    """),
                    {"uid": stopped.state.scope.account_id},
                )
            ).one()
            assert tuple(account_control) == (
                stopped.state.revision,
                True,
                None,
                None,
                0,
                2,
                None,
                None,
            )
            shared_control = (
                await connection.execute(
                    text("""
                    SELECT control_revision, armed, emergency_stop, locked, restart_latch_required
                    FROM public.demo_automation_state WHERE id=1
                    """)
                )
            ).one()
            assert tuple(shared_control) == (shared_revision, False, True, True, True)
            return shared_control.control_revision

    def downgrade_operational(connection):
        migration = MigrationContext.configure(
            connection,
            opts={"fn": lambda heads, _: graph._downgrade_revs("0061", heads)},
        )
        assert migration.get_current_heads() == ("0062",)
        with Operations.context(migration), migration.begin_transaction():
            migration.run_migrations()

    async with owner.begin() as connection:
        await connection.run_sync(owner61._migrate_to, graph, "0061", "0062")
    await verify_retained_after_transition("0062")
    async with owner.begin() as connection:
        await connection.run_sync(downgrade_operational)
    await verify_retained_after_transition("0061")
    async with owner.begin() as connection:
        await connection.run_sync(owner61._migrate_to, graph, "0061", "0062")
    await verify_retained_after_transition("0062")
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.from_head("0062")
    )
    assert roles.observation.database_head == "0062"
    assert roles.startup_admission is roles.execution_authority is False
    await manual_startup._assert_actual_stopped_startup(selected, stopped, 2, "0062")
    await verify_retained_after_transition("0062", shared_revision=4)
    await _assert_stopped_legacy_exposure_0063(owner, selected)
    post_recovery_revision = await verify_retained_after_transition(
        "0063", shared_revision=4
    )
    await manual_startup._assert_actual_stopped_startup(
        selected, stopped, post_recovery_revision, "0063"
    )
    await verify_retained_after_transition(
        "0063", shared_revision=post_recovery_revision + 2
    )


async def _assert_stopped_legacy_exposure_0063(owner, selected):
    from scripts import current0063_migration_pin

    graph = ScriptDirectory.from_config(
        current0063_migration_pin.successor_migration_config_v1(ROOT)
    )
    async with owner.begin() as connection:
        await connection.run_sync(owner61._migrate_to, graph, "0062", "0063")

    relations = (
        "orders",
        "positions",
        "protective_orders",
        "trades",
        "native_live_controls_v1",
        "native_live_reservations_v1",
    )
    flat = dict.fromkeys(relations, False)
    call = text("SELECT public.ctcc_stopped_legacy_exposure_v63()")
    grants = text("""
        SELECT pg_catalog.jsonb_object_agg(
                   relation, pg_catalog.has_table_privilege('public.' || relation, 'SELECT')
               ), pg_catalog.has_function_privilege(
                   'public.ctcc_stopped_legacy_exposure_v63()', 'EXECUTE'
               )
        FROM pg_catalog.unnest(CAST(:relations AS text[])) AS item(relation)
    """)
    for name, factory in (
        ("writer", selected.writer_factory),
        ("custody", selected.custody_factory),
        ("frame", selected.frame_reader_factory),
    ):
        async with factory() as session, session.begin():
            direct_reads, can_execute = (
                await session.execute(grants, {"relations": list(relations)})
            ).one()
            assert direct_reads == flat
            assert can_execute is (name == "writer")
        with pytest.raises(DBAPIError) as denied:
            async with factory() as session, session.begin():
                await session.execute(
                    text("SELECT 1 FROM public.native_live_controls_v1 LIMIT 1")
                    if name == "writer"
                    else call
                )
        assert denied.value.orig.sqlstate == "42501"

    async def observe(expected):
        async with selected.writer_factory() as session, session.begin():
            value = await session.scalar(call)
        assert type(value) is dict and value == expected
        assert all(type(flag) is bool for flag in value.values())

    await observe(flat)
    await observe(flat)

    # Disposable Lab only. This unlatched control has no Arm and an expired lease.
    live_uid = "8800063"
    stored = text("""
        SELECT pg_catalog.to_jsonb(control)::text FROM public.native_live_controls_v1 AS control
        WHERE environment='live' AND account_uid=:uid
    """)
    async with owner.begin() as connection:
        await connection.execute(
            text("""
                INSERT INTO public.native_live_controls_v1
                  (environment, account_uid, main_uid, credential_session_sha256,
                   live_writer_oid, revision, source_revision_sha256, policy_sha256,
                   process_sha256, emergency_stop, armed, lease_until, per_trade_risk_cap,
                   portfolio_risk_cap, margin_cap, micro_notional_cap)
                VALUES ('live', :uid, :uid, pg_catalog.repeat('1', 64),
                    (SELECT datdba FROM pg_catalog.pg_database
                     WHERE datname=pg_catalog.current_database()),
                    1, pg_catalog.repeat('2', 64), pg_catalog.repeat('3', 64),
                    pg_catalog.repeat('4', 64), false, false,
                    pg_catalog.clock_timestamp()-interval '1 minute', 0.5, 1, 5, 20)
            """),
            {"uid": live_uid},
        )
        original = await connection.scalar(stored, {"uid": live_uid})
        assert type(original) is str
    try:
        await observe({**flat, "native_live_controls_v1": True})
        async with owner.begin() as connection:
            assert await connection.scalar(stored, {"uid": live_uid}) == original
    finally:
        async with owner.begin() as connection:
            await connection.execute(
                text("""
                    DELETE FROM public.native_live_controls_v1
                    WHERE environment='live' AND account_uid=:uid
                """),
                {"uid": live_uid},
            )
    await observe(flat)


async def _assert_armed_preledger_release_0058(owner, selected):
    from datetime import UTC, timedelta

    from app.database.repositories.demo_control_current56_v1 import (
        DemoControlRepository0056V1,
    )
    from app.trade_qualification import demo_control as control
    from app.trade_qualification import native_demo_control_owner_v2 as facade
    from app.trade_qualification.demo_control_runtime import DemoControlOwner
    from tests.controlled_writer_coverage_fixtures import _store_control_fixture

    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    scope = control.ControlScope("demo", "730053")
    pins = control.ControlPins("1" * 64, "2" * 64, "3" * 64)
    clock = text("SELECT pg_catalog.clock_timestamp()")
    seed_command = sha(b"preledger release expired fixture start")
    async with owner.begin() as connection:
        now = await connection.scalar(clock)
        seed = control.acquire(
            None,
            scope=scope,
            owner_sha256=sha(b"preledger release expired fixture owner"),
            pins=pins,
            now=now - timedelta(seconds=control.LEASE_SECONDS + 1),
        )
        seed_event = await _store_control_fixture(
            connection,
            seed,
            command_id=seed_command,
            action="acquire",
            previous_sha256=None,
        )

    def repository(expected_event):
        return DemoControlRepository0056V1(
            selected,
            roles=roles,
            scope=scope,
            clock=lambda: datetime.now(UTC),
            profile=profiles.DB0058,
            expected_acquire_event=expected_event,
        )

    writer = repository(seed_event)
    runtime_owner = DemoControlOwner(writer, scope, pins)
    acquired = await runtime_owner.start()
    assert acquired.state.revision == 2 and acquired.state.arm_request_id is None
    arm_command = sha(b"preledger release declared synthetic Arm")
    async with owner.begin() as connection:
        now = await connection.scalar(clock)
        # Only this fixture-owned database state is synthetic. The test never
        # registers a native submission capability or changes a safety check.
        state = control.advance(
            acquired.state,
            owner_sha256=runtime_owner.owner_sha256,
            owner_epoch=acquired.state.owner_epoch,
            expected_revision=acquired.state.revision,
            action="arm_requested",
            command_id=arm_command,
            now=now,
            arm_expires_at=min(
                acquired.state.lease_until,
                now + timedelta(seconds=control.MAX_ARM_SECONDS),
            ),
        )
        arm_event = await _store_control_fixture(
            connection,
            state,
            command_id=arm_command,
            action="arm_requested",
            previous_sha256=acquired.event_sha256,
        )
    armed = await writer.read(scope)
    assert (armed.state, armed.event_sha256) == (state, arm_event)
    assert armed.state.arm_intent_current(armed.observed_at)
    # The post-retirement owner already has local Arm revoked, but its durable
    # journal could still contain Arm. Replay the actual fixture read for it.
    runtime_owner._observation = armed
    assert (
        runtime_owner.observed_arm_intent is runtime_owner.execution_authority is False
    )
    release = await facade._OPERATIONS["release"](runtime_owner)
    assert release.state.revision == armed.state.revision + 1
    assert release.state.owner_epoch == armed.state.owner_epoch
    assert release.state.owner_sha256 == armed.state.owner_sha256
    assert release.state.pins == armed.state.pins
    assert release.state.emergency_stop is armed.state.emergency_stop is False
    assert release.state.arm_request_id is release.state.arm_expires_at is None
    assert (
        release.state.lease_until
        == release.state.updated_at
        < armed.state.arm_expires_at
    )
    assert (
        runtime_owner.observed_arm_intent is runtime_owner.execution_authority is False
    )

    reopened = await writer.read(scope)
    assert (reopened.state, reopened.event_sha256) == (
        release.state,
        release.event_sha256,
    )
    successor = DemoControlOwner(repository(reopened.event_sha256), scope, pins)
    reacquired = await successor.start()
    assert reacquired.state.revision == release.state.revision + 1
    assert reacquired.state.owner_epoch == release.state.owner_epoch + 1
    assert (
        reacquired.state.owner_sha256
        == successor.owner_sha256
        != release.state.owner_sha256
    )
    assert reacquired.state.updated_at < armed.state.lease_until
    assert reacquired.state.arm_request_id is reacquired.state.arm_expires_at is None
    assert successor.observed_arm_intent is successor.execution_authority is False

    async with owner.begin() as connection:
        rows = await connection.execute(
            text("""
                SELECT control_revision, action, previous_sha256, event_sha256
                FROM public.demo_control_journal
                WHERE environment='demo' AND account_id=:uid
                ORDER BY control_revision
            """),
            {"uid": scope.account_id},
        )
        assert [tuple(row) for row in rows] == [
            (1, "acquire", None, seed_event),
            (2, "acquire", seed_event, acquired.event_sha256),
            (3, "arm_requested", acquired.event_sha256, arm_event),
            (4, "release", arm_event, release.event_sha256),
            (5, "acquire", release.event_sha256, reacquired.event_sha256),
        ]
        assert (
            await connection.scalar(
                text("""
            SELECT NOT EXISTS (SELECT FROM public.qualification_reservations)
               AND NOT EXISTS (SELECT FROM public.qualification_reservation_transitions)
               AND NOT EXISTS (SELECT FROM public.qualification_submission_outcomes)
               AND NOT EXISTS (SELECT FROM public.orders)
               AND NOT EXISTS (SELECT FROM public.okx_demo_order_state)
        """)
            )
            is True
        )


async def _restart_database(endpoint):
    async with asyncio.timeout(45):
        reader, pipe = await asyncio.open_unix_connection(
            endpoint, limit=len(_RESTART_REPLY)
        )
        try:
            pipe.write(_RESTART_REQUEST)
            await pipe.drain()
            pipe.write_eof()
            assert await reader.readexactly(len(_RESTART_REPLY)) == _RESTART_REPLY
            assert await reader.read(1) == b""
        finally:
            pipe.close()
            await pipe.wait_closed()


@pytest.mark.skipif(
    _RESTART_SOCKET_ENV not in os.environ,
    reason="requires the isolated single-request PostgreSQL restart supervisor",
)
async def test_actual0058_configuration_recovers_across_process_and_postgres_restart(
    _actual58_demo_lab,
    _graceful_restart_socket,
):
    owner, _, names = _actual58_demo_lab
    prepared = await _child(owner, "prepare")
    before = await _snapshot(owner)
    saved = before[2]
    assert sha(canonical(saved)) == prepared["prepared_sha256"]
    assert saved["intent_id"] == prepared["intent_id"]
    assert before[4] == prepared["control_event_sha256"]

    await _restart_database(_graceful_restart_socket)
    after = await _snapshot(owner)
    reopened = await _snapshot(owner)
    assert after[0][0] == reopened[0][0] > before[0][0]
    assert len({before[0][1], after[0][1], reopened[0][1]}) == 3
    assert before[0][2:] == after[0][2:] == reopened[0][2:]
    assert before[1:] == after[1:] == reopened[1:]

    await demo._cold_configuration_database_expiry(
        owner,
        max(
            datetime.fromisoformat(prepared[key])
            for key in (
                "lease_until",
                "original_expires_at",
            )
        ),
    )
    _, _, retained = await demo._upgrade_retained_cold_configuration(
        owner, names, owner61
    )
    assert retained == saved
    recovered = await _child(
        owner, "recover", uid=prepared["uid"], intent_id=prepared["intent_id"]
    )
    assert recovered["pid"] != prepared["pid"]
    assert recovered["classification"] == "not_sent"
    assert recovered["ledger_revision"] == 2
    assert recovered["control_event_sha256"] == prepared["control_event_sha256"]
    async with owner.begin() as connection:
        intent, result = await demo._cold_configuration_storage(connection)
        assert intent == {**saved, "phase": "not_sent", "latest_result_sequence": 1}
        assert result is not None and result["attempt_id"] is None
        assert result["result_id"] == recovered["result_id"]
        assert result["db_transaction_id"] != saved["db_transaction_id"]
