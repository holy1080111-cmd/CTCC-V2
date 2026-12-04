"""Faults against one-use Stop on the native disposable PostgreSQL worker."""

from __future__ import annotations

import asyncio
import ssl
from dataclasses import asdict
from uuid import UUID

import asyncpg
from sqlalchemy import event, text

from scripts import retained0055_negative_stop_reassert_v1 as stop
from scripts import retained_pg_bootstrap_custody_v1 as custody

FAULTS = (
    "stop-journal-rollback",
    "stop-lost-commit",
    "stop-trigger-canary",
    "stop-default-canary",
)
_FIXTURE_IDENTITY = text("""SELECT current_user::pg_catalog.text,
 session_user::pg_catalog.text, pg_catalog.current_database(),
 d.oid::pg_catalog.int8, d.datdba::pg_catalog.int8,
 (pg_catalog.pg_control_system()).system_identifier::pg_catalog.text,
 pg_catalog.current_setting('data_directory'), pg_catalog.current_setting('cluster_name'),
 pg_catalog.pg_postmaster_start_time(), pg_catalog.pg_backend_pid(),
 a.backend_start, s.ssl, s.version,
 pg_catalog.host(pg_catalog.inet_server_addr()), pg_catalog.inet_server_port(),
 pg_catalog.current_setting('transaction_read_only')
 FROM pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_stat_activity a
 JOIN pg_catalog.pg_stat_ssl s ON s.pid=a.pid
 WHERE d.datname=pg_catalog.current_database() AND a.pid=pg_catalog.pg_backend_pid()""")
_HEAD = text("SELECT version_num FROM public.alembic_version LIMIT 2")
_JOURNAL = text("""SELECT pg_catalog.count(*)
 FROM public.audit_logs WHERE action=:action""")
_OPERATION_JOURNAL = text("""SELECT pg_catalog.count(*)
 FROM public.audit_logs WHERE id=:operation AND action=:action""")
_WITNESS_CLIENTS = text("""SELECT a.pid,a.usesysid::pg_catalog.int8,
 pg_catalog.host(a.client_addr),s.ssl
 FROM pg_catalog.pg_stat_activity a
 LEFT JOIN pg_catalog.pg_stat_ssl s ON s.pid=a.pid
 WHERE a.datid=:database_oid AND a.backend_type='client backend'
   AND a.pid<>pg_catalog.pg_backend_pid()
 ORDER BY a.pid""")
_CANARY = "public.ctcc_test_stop_fault_canary"
_CANARY_STATE = text(f"SELECT last_value,is_called FROM {_CANARY}")
_TRIGGER_BODY = f"""BEGIN
 PERFORM pg_catalog.nextval('{_CANARY}'::pg_catalog.regclass);
 RETURN NEW;
END;"""
_DEFAULT_BODY = f"""BEGIN
 PERFORM pg_catalog.nextval('{_CANARY}'::pg_catalog.regclass);
 RETURN CURRENT_TIMESTAMP;
END;"""


def _need(value):
    if value is not True:
        raise AssertionError("native_pg3_disposable_stop_fault_unverified") from None


async def _fixture_identity(connection, record, *, read_only):
    identity = (await connection.execute(_FIXTURE_IDENTITY)).one()
    _need(
        tuple(identity[:5])
        == (
            record.owner_name,
            record.owner_name,
            record.database,
            record.database_oid,
            record.owner_oid,
        )
        and type(identity[5]) is str
        and custody._sha(identity[5].encode("ascii")) == record.system_identifier_sha256
        and tuple(identity[6:9])
        == ("/run/data", record.cluster_name, record.postmaster_started)
        and type(identity[9]) is int
        and identity[10] is not None
        and identity[11] is True
        and identity[12] in ("TLSv1.2", "TLSv1.3")
        and tuple(identity[13:]) == ("127.0.0.1", custody.PORT, read_only)
    )
    _need((await connection.execute(_HEAD)).scalars().all() == ["0055"])
    return identity[9], identity[10]


async def _readback(
    engine,
    record,
    pins,
    operation,
    before,
    *,
    revision,
    expected_control=None,
    canary=None,
    witness_writer_pid=None,
):
    awaiting_commit = witness_writer_pid is not None
    if awaiting_commit:
        _need(
            revision == 1
            and canary is None
            and type(witness_writer_pid) is int
            and witness_writer_pid > 0
            and record.origin is custody._Origin.FRESH_STOPPED55_NEGATIVE
            and record.engine is engine
            and record.pins is pins
            and record.phase is custody._Phase.COMMIT_ATTEMPTED
            and record.commit_attempts == 1
            and type(operation) is UUID
            and operation.hex == record.operation_id
        )
        custody._guard()
    async with engine.connect() as connection:
        transaction = (
            await connection.begin()
            if awaiting_commit
            else await stop._begin(connection, pins, stop._Phase.READ)
        )
        try:
            if awaiting_commit:
                # The witness must coexist with the original paused writer.
                # The production one-client admission stays in force elsewhere.
                for statement in stop.canonical._READBACK_SETTINGS:
                    await connection.exec_driver_sql(statement)
                _need(
                    await custody._read_maintenance_lock_profile_v1(connection)
                    == record.maintenance_lock_profile_sha256
                )
                await stop.owner.rows.heap_am.require_native_owner_storage_v1(
                    connection
                )
            backend = await _fixture_identity(connection, record, read_only="on")
            if awaiting_commit:
                clients = await connection.execute(
                    _WITNESS_CLIENTS, {"database_oid": record.database_oid}
                )
                _need(
                    backend[0] != witness_writer_pid
                    and [tuple(row) for row in clients]
                    == [(witness_writer_pid, record.owner_oid, "127.0.0.1", True)]
                )
            observed_control = await connection.scalar(stop._CONTROL_SQL)
            # The writer's paused reader does not prove PostgreSQL has
            # committed. Admit only the exact stopped pre-commit snapshot
            # while waiting, within this independent read-only transaction.
            pending = awaiting_commit and observed_control == before["control"]
            observed_revision = 0 if pending else revision
            control = stop._control(observed_control, revision=observed_revision)
            _need(
                control["armed"] is False and control["restart_latch_required"] is True
            )
            _need(
                await connection.scalar(_JOURNAL, {"action": stop.ACTION})
                == observed_revision
            )
            _need(
                await connection.scalar(
                    _OPERATION_JOURNAL, {"operation": operation, "action": stop.ACTION}
                )
                == observed_revision
            )
            if pending:
                return None
            if awaiting_commit:
                original = stop._control(before["control"], revision=0)
                _need(
                    control
                    == {
                        **original,
                        "control_revision": 1,
                        "lock_reasons": [*original["lock_reasons"], stop.guard.REASON],
                    }
                )
                return backend
            if canary is not None:
                _need(observed_control == before["control"])
                _need(
                    tuple((await connection.execute(_CANARY_STATE)).one()) == (1, False)
                )
                attached, expected_body = canary
                _need(await connection.scalar(attached) == expected_body)
                try:
                    await stop._checked_control_audit_metadata_v1(
                        connection, before["row_layouts"], record.owner_oid
                    )
                except stop.guard.NegativeStopGuardRefused:
                    pass
                except stop.guard.baseline.Retained0017CatalogRefused:
                    # The raw SQL parser refuses the default's user function OID
                    # before the canonical builtin default comparison.
                    _need(expected_body == _DEFAULT_BODY)
                else:
                    _need(False)
            else:
                actual = await stop._observe(connection, pins, stop._Phase.READ)
                if revision == 0:
                    _need(actual == before)
                else:
                    journal = await stop._project(
                        connection,
                        actual["row_layouts"],
                        stop._Projection.NEW_JOURNAL,
                        operation,
                    )
                    _need(journal[0] == 1 and expected_control is not None)
                    await stop._verify_delta(
                        connection, before, actual, expected_control, operation, journal
                    )
                    await stop._verify_fresh_journal_uuid_utc(connection, operation)
            return backend
        finally:
            await transaction.rollback()


async def _install_canary(engine, record, pins, *, trigger):
    async with engine.connect() as connection:
        transaction = await stop._begin(connection, pins, stop._Phase.WRITE)
        try:
            await _fixture_identity(connection, record, read_only="off")
            await connection.exec_driver_sql(f"CREATE SEQUENCE {_CANARY}")
            if trigger:
                await connection.exec_driver_sql(
                    "CREATE OR REPLACE FUNCTION public.demo_automation_control_revision_guard()"
                    f" RETURNS trigger LANGUAGE plpgsql AS $_ctcc$\n{_TRIGGER_BODY}\n$_ctcc$"
                )
                attached = text("""SELECT pg_catalog.btrim(p.prosrc, chr(10))
 FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid
 WHERE t.tgrelid='public.demo_automation_state'::pg_catalog.regclass
   AND t.tgname='demo_automation_control_revision_guard' AND t.tgenabled='O'""")
            else:
                await connection.exec_driver_sql(
                    "CREATE FUNCTION public.ctcc_test_stop_fault_default() "
                    f"RETURNS timestamptz LANGUAGE plpgsql AS $_ctcc$\n{_DEFAULT_BODY}\n$_ctcc$"
                )
                await connection.exec_driver_sql(
                    "ALTER TABLE public.audit_logs ALTER COLUMN occurred_at "
                    "SET DEFAULT public.ctcc_test_stop_fault_default()"
                )
                attached = text("""SELECT pg_catalog.btrim(p.prosrc, chr(10))
 FROM pg_catalog.pg_attrdef ad
 JOIN pg_catalog.pg_attribute a ON a.attrelid=ad.adrelid AND a.attnum=ad.adnum
 JOIN pg_catalog.pg_depend d ON d.classid='pg_catalog.pg_attrdef'::pg_catalog.regclass
      AND d.objid=ad.oid AND d.refclassid='pg_catalog.pg_proc'::pg_catalog.regclass
 JOIN pg_catalog.pg_proc p ON p.oid=d.refobjid
 WHERE a.attrelid='public.audit_logs'::pg_catalog.regclass AND a.attname='occurred_at'
   AND p.oid='public.ctcc_test_stop_fault_default()'::pg_catalog.regprocedure""")
            expected_body = _TRIGGER_BODY if trigger else _DEFAULT_BODY
            _need(await connection.scalar(attached) == expected_body)
            _need(tuple((await connection.execute(_CANARY_STATE)).one()) == (1, False))
            await transaction.commit()
        except BaseException:
            if transaction.is_active:
                await transaction.rollback()
            raise
    return attached, expected_body


class _JournalRollback(RuntimeError):
    """Controlled fixture failure after the real INSERT completed."""


class _JournalFault:
    def __init__(self, record, *, lost_commit):
        self.record = record
        self.lost_commit = lost_commit
        self.writer = None
        self.writer_pid = None
        self.transport = None
        self.paused = asyncio.Event()

    def after_cursor_execute(
        self, connection, cursor, _sql, _parameters, context, many
    ):
        if (
            context.compiled is None
            or context.compiled.statement is not stop._INSERT_SQL
        ):
            return
        _need(
            not many
            and cursor.rowcount == 1
            and self.writer is None
            and self.record.phase is custody._Phase.CLAIMED
            and self.record.task is asyncio.current_task()
        )
        self.writer = connection
        if not self.lost_commit:
            raise _JournalRollback from None

    def commit(self, connection):
        if connection is not self.writer:
            return
        _need(
            self.lost_commit
            and self.transport is None
            and self.record.phase is custody._Phase.COMMIT_ATTEMPTED
            and self.record.commit_attempts == 1
            and self.record.task is asyncio.current_task()
        )
        driver = connection.connection.driver_connection
        _need(type(driver) is asyncpg.Connection)
        self.writer_pid = driver.get_server_pid()
        _need(type(self.writer_pid) is int and self.writer_pid > 0)
        transport = driver._transport
        _need(
            isinstance(transport, asyncio.Transport)
            and transport.get_extra_info("peername") == ("127.0.0.1", custody.PORT)
            and isinstance(transport.get_extra_info("ssl_object"), ssl.SSLObject)
            and transport.is_reading()
        )
        # Suppress receipt of the reply while the original driver sends COMMIT.
        transport.pause_reading()
        self.transport = transport
        _need(not transport.is_reading())
        self.paused.set()

    async def prove_commit_without_ack(self, engine, pins, operation, before):
        await self.paused.wait()
        try:
            async with asyncio.timeout(30):
                while True:
                    _need(
                        self.transport is not None
                        and not self.transport.is_reading()
                        and not self.transport.is_closing()
                    )
                    witness = await _readback(
                        engine,
                        self.record,
                        pins,
                        operation,
                        before,
                        revision=1,
                        witness_writer_pid=self.writer_pid,
                    )
                    if witness is not None:
                        _need(
                            witness[0] != self.writer_pid
                            and not self.transport.is_reading()
                            and not self.transport.is_closing()
                        )
                        return witness
                    await asyncio.sleep(0.05)
        finally:
            # Drop only the writer's paused TLS session, even on witness failure.
            self.transport.abort()


async def _invoke_stop(lease, engine, pins, archive, expected_after_sha256):
    return await stop._run_owned_stopped55_negative_v1(
        lease,
        engine,
        pins,
        archive,
        expected_after_sha256=expected_after_sha256,
        verify_fresh_fixture_journal=True,
    )


async def _invoke_refusal(
    lease, engine, pins, archive, expected_after_sha256, *, terminal
):
    try:
        await _invoke_stop(lease, engine, pins, archive, expected_after_sha256)
    except stop.NegativeStopCommitUnknown as error:
        _need(
            terminal == "commit_unknown"
            and type(error) is stop.NegativeStopCommitUnknown
        )
        return error.operation_id
    except (
        stop.NegativeStopRefused,
        stop.guard.NegativeStopGuardRefused,
        stop.owner.Retained0017UpgradeRefused,
        stop.owner.target55.Current0055CatalogError,
    ) as error:
        # Before-claim catalog refusal can occur in the separately pinned
        # continuity replay, before the Stop writer has opened a transaction.
        _need(
            terminal == "callback_refused"
            or (terminal == "rolled_back" and type(error) is stop.NegativeStopRefused)
        )
        return None
    _need(False)


async def _spent_refuses(lease, engine, pins, archive, expected_after_sha256, record):
    _need(
        custody._RECORDS.get(id(lease)) is record
        and record.phase is custody._Phase.UNKNOWN
        and record.engine is engine
        and record.pins is pins
    )
    try:
        await _invoke_stop(lease, engine, pins, archive, expected_after_sha256)
    except custody.RetainedBootstrapRefused:
        return True
    _need(False)


async def exercise_armed_fixture(
    lease, engine, pins, archive, expected_after_sha256, fault
):
    """Exercise only the genuine stopped, disposable clone's admitted capability."""
    _need(type(fault) is str and fault in FAULTS)
    record = custody._require_stopped55_negative_v1(lease, engine, pins)
    _need(
        record.origin is custody._Origin.FRESH_STOPPED55_NEGATIVE
        and record.commit_attempts == 0
    )
    operation = UUID(hex=record.operation_id)
    before = await stop._read(
        engine, pins, expected_after_sha256=expected_after_sha256, _custody=lease
    )
    stop._control(before["control"], revision=0)
    canary = observer = witness = expected_control = None
    lost_commit = fault == "stop-lost-commit"
    if fault in ("stop-trigger-canary", "stop-default-canary"):
        canary = await _install_canary(
            engine, record, pins, trigger=fault == "stop-trigger-canary"
        )
        terminal, revision = "callback_refused", 0
        for _ in range(2):
            _need(
                await _invoke_refusal(
                    lease,
                    engine,
                    pins,
                    archive,
                    expected_after_sha256,
                    terminal=terminal,
                )
                is None
            )
            _need(record.phase is custody._Phase.READY and record.commit_attempts == 0)
    else:
        terminal, revision = (
            ("commit_unknown", 1) if lost_commit else ("rolled_back", 0)
        )
        if lost_commit:
            async with engine.connect() as connection:
                transaction = await stop._begin(connection, pins, stop._Phase.READ)
                try:
                    await _fixture_identity(connection, record, read_only="on")
                    expected_control = await stop._project(
                        connection,
                        before["row_layouts"],
                        stop._Projection.EXPECTED_CONTROL,
                    )
                    _need(expected_control[0] == 1)
                finally:
                    await transaction.rollback()
        probe = _JournalFault(record, lost_commit=lost_commit)
        sync_engine = engine.sync_engine
        event.listen(sync_engine, "after_cursor_execute", probe.after_cursor_execute)
        event.listen(sync_engine, "commit", probe.commit)
        try:
            if lost_commit:
                observer = asyncio.create_task(
                    probe.prove_commit_without_ack(engine, pins, operation, before)
                )
            observed_operation = await _invoke_refusal(
                lease, engine, pins, archive, expected_after_sha256, terminal=terminal
            )
            _need(probe.writer is not None)
            if lost_commit:
                witness = await observer
                _need(observed_operation == operation and probe.transport.is_closing())
            else:
                _need(observed_operation is None and not probe.paused.is_set())
        finally:
            if observer is not None:
                if not observer.done():
                    observer.cancel()
                await asyncio.gather(observer, return_exceptions=True)
            event.remove(sync_engine, "commit", probe.commit)
            event.remove(
                sync_engine, "after_cursor_execute", probe.after_cursor_execute
            )
        _need(
            await _spent_refuses(
                lease, engine, pins, archive, expected_after_sha256, record
            )
        )
    _need(record.commit_attempts == revision)
    readbacks = [
        await _readback(
            engine,
            record,
            pins,
            operation,
            before,
            revision=revision,
            expected_control=expected_control,
            canary=canary,
        )
        for _ in range(2)
    ]
    _need(readbacks[0] != readbacks[1] and witness not in readbacks)
    return {
        "database_head": "0055",
        "terminal": terminal,
        "commit_attempts": record.commit_attempts,
        "fault_injection_verified": True,
        "persisted_state_verified": True,
        "repeat_write_refused": True,
        "canary_invocations": None if canary is None else 0,
    }


async def run_stop_fault(resources, source, fault):
    """Create the existing genuine cold and stopped fixture chain for one fault."""
    _need(
        type(resources) is custody.FreshCanonical17ResourcesV1
        and type(fault) is str
        and fault in FAULTS
    )
    migration, stopped, migration_pins = await custody._exercise_fresh_upgrade_v1(
        resources, source, seal_stopped=True
    )
    _need(type(stopped) is custody._StoppedFresh55 and not custody._FRESH_STOPPED55)
    route = asdict(custody._source_pin_object(migration_pins).route)
    route["database_head"] = "0055"
    request = {
        "route": route,
        "source": source,
        "maintenance_settings_sha256": migration_pins.maintenance_settings_sha256,
    }
    files = custody.RetainedBootstrapFilesV1(
        **asdict(resources),
        cold_directory=str(stopped.directory),
        cold_manifest_file=str(stopped.inventory_path),
    )
    custody._FRESH_STOPPED55[id(stopped)] = stopped
    try:
        result = await custody._execute_stopped55_v1(
            request, files, negative_stop=True, fresh_stopped=stopped, fault_lane=fault
        )
    finally:
        custody._FRESH_STOPPED55.pop(id(stopped), None)
    _need(result["system_identifier_sha256"] == migration["system_identifier_sha256"])
    _need(result["origin_sha256"] == stopped.inventory[3])
    return result
