"""Fixed faults for the isolated native PG3 fresh migration fixture."""

import asyncio
import inspect
import os
import sys
import threading
import time
from pathlib import Path

from sqlalchemy import text

from scripts import retained0017_bootstrap_catalog_v2 as bootstrap
from scripts import retained0017_owner_upgrade_0055_v1 as owner
from scripts import retained_pg_bootstrap_custody_v1 as custody

_MIGRATION_FAULTS = {
    "migration-rehearsal-fault": ("rehearsal", "rollback", 3),
    "migration-final-fault": ("final", "rollback", 5),
    "migration-rehearsal-null": ("rehearsal", "null", 3),
    "migration-final-null": ("final", "null", 5),
    "migration-lost-commit": ("commit_attempted", "commit", 6),
    "migration-lost-readback": ("readback_only", "readback", 7),
}
_NULL_FIXTURE = (
    "actor='declared_fresh_cold' AND action='null_retention' "
    "AND resource_type='synthetic' AND resource_id='source17-cold-acceptance'"
)
_GENERATION = text("""
    SELECT pg_catalog.pg_postmaster_start_time(),
           pg_catalog.current_setting('data_directory'),
           pg_catalog.current_setting('cluster_name')
""")


class _DeclaredMigrationFault(RuntimeError):
    """A measured test fault after an actual migration or commit boundary."""


def _require(condition, code):
    if condition is not True:
        raise AssertionError(code) from None


def _anchor(function, statement):
    lines, start = inspect.getsourcelines(function)
    matches = [
        start + offset for offset, line in enumerate(lines) if line.strip() == statement
    ]
    _require(len(matches) == 1, "migration_fault_source_anchor_changed")
    return matches[0]


def _flip_sql_null(connection, record):
    _require(
        connection.engine is record.engine.sync_engine and connection.in_transaction(),
        "migration_fault_original_write_transaction_required",
    )
    existing = connection.execute(
        text(
            f"SELECT id, pg_catalog.to_jsonb(a)::pg_catalog.text "
            f'FROM public.audit_logs AS a WHERE {_NULL_FIXTURE} AND a."before" IS NULL'
        )
    ).all()
    _require(len(existing) == 1, "migration_fault_source_sql_null_missing")
    audit_id, projected = existing[0]
    changed = connection.execute(
        text("""
            UPDATE public.audit_logs AS a SET "before"='null'::pg_catalog.jsonb
            WHERE id=:audit_id AND a."before" IS NULL
            RETURNING pg_catalog.to_jsonb(a)::pg_catalog.text,
                      a."before" IS NOT NULL AND a."before"='null'::pg_catalog.jsonb
        """),
        {"audit_id": audit_id},
    ).all()
    _require(
        len(changed) == 1 and tuple(changed[0]) == (projected, True),
        "migration_fault_sql_json_null_delta_not_observed",
    )


class _Trace:
    def __init__(self, owned, record, phase, kind):
        self.owned = owned
        self.record = record
        self.phase = phase
        self.kind = kind
        self.hits = 0
        self.before = None
        self.final = None
        self.null_projection_refused = False
        self.migration_raised = False
        self.commit_code = owner._commit_once.__code__
        self.migrate_code = owner._migrate.__code__
        self.after_code = owner._after.__code__
        self.migrate_end = _anchor(
            owner._migrate, '_need(migration.get_current_heads() == ("0055",))'
        )
        self.commit_returned = _anchor(owner._commit_once, "committed = True")
        self.readback_started = _anchor(
            owner._after,
            "layouts = await _target55_layouts_v1(connection, pins, read_only=read_only)",
        )
        self.projection_check = _anchor(
            owner._after,
            'projection.require_preserved_projection_v1(before["expected_projection"], actual)',
        )

    def _hit(self):
        current = custody._record(self.owned)
        _require(
            current is self.record
            and current.origin is custody._Origin.FRESH_FIXTURE
            and not current.preserved_apply_confirmed
            and current.phase.value == self.phase
            and self.hits == 0,
            "migration_fault_live_fixture_phase_required",
        )
        self.hits += 1

    def observe(self, frame, event, arg):
        code = frame.f_code
        if code is self.commit_code:
            if event == "call" and self.before is None:
                _require(
                    frame.f_locals["_custody"] is self.owned
                    and frame.f_locals["pins"] is self.record.pins,
                    "migration_fault_unowned_apply",
                )
                self.before = frame.f_locals["expected"]
            if event == "line" and frame.f_lineno == self.commit_returned:
                self.final = frame.f_locals["final"]
                if self.kind == "commit":
                    self._hit()
                    raise _DeclaredMigrationFault("migration_fault_lost_commit_result")
        elif code is self.migrate_code:
            if event == "call":
                self.migration_raised = False
            elif event == "exception":
                self.migration_raised = True
            if (
                event == "return"
                and frame.f_lineno == self.migrate_end
                and self.migration_raised is False
                and self.record.phase.value == self.phase
                and self.kind in {"rollback", "null"}
            ):
                self._hit()
                if self.kind == "rollback":
                    raise _DeclaredMigrationFault("migration_fault_after_real_ddl")
                _flip_sql_null(frame.f_locals["sync_connection"], self.record)
        elif code is self.after_code:
            if (
                event == "line"
                and frame.f_lineno == self.readback_started
                and frame.f_locals["read_only"] is True
                and self.kind == "readback"
            ):
                _require(
                    frame.f_locals["connection"].engine is self.record.engine,
                    "migration_fault_foreign_readback",
                )
                self._hit()
                raise _DeclaredMigrationFault(
                    "migration_fault_lost_independent_readback"
                )
            if (
                event == "exception"
                and frame.f_lineno == self.projection_check
                and self.kind == "null"
                and self.hits == 1
                and arg[0] is owner.projection.Retained0017ProjectionRefused
            ):
                self.null_projection_refused = True
        else:
            return None
        return self.observe


def _require_unknown_fixture(owned, record):
    custody._guard()
    # The spent write lease cannot query through _record. Verify the same
    # descriptor, process and task here solely for the private read-only audit.
    _require(
        custody._RECORDS.get(id(owned)) is record
        and record.owner is owned
        and record.origin is custody._Origin.FRESH_FIXTURE
        and record.phase is custody._Phase.UNKNOWN
        and record.preserved_apply_confirmed is False
        and record.engine is not None
        and record.process_id == os.getpid()
        and record.thread_id == threading.get_ident()
        and record.task is asyncio.current_task()
        and not record.task.cancelling()
        and time.monotonic_ns() < record.deadline_ns
        and custody._namespaces() == record.namespaces
        and custody._directory_identity(os.fstat(record.working_fd))
        == record.working_identity
        and record.server.returncode is None
        and not custody._child_exited(record.server),
        "migration_fault_spent_fixture_identity_changed",
    )


async def _observe_rolled_back(connection, pins, before):
    baseline = owner.baseline
    await owner._actor(connection, pins, "0017", read_only=True)
    components = (
        ("scope", baseline.SAFE_CATALOG_SQL.removeprefix("\nSELECT ")),
        ("functions", baseline._source_functions_predicate()),
        ("language", baseline._LANGUAGE_ADMISSION_SQL),
        ("nonpublic", baseline._unknown_nonpublic_objects_predicate()),
    )
    combined = "SELECT " + " AND ".join(part for _, part in components)
    await baseline._require_raw_catalog_admission_v1(connection, combined, components)
    contract = baseline.source17_contract_v1()
    await connection.exec_driver_sql(
        "LOCK TABLE "
        + ",".join('public."' + name + '"' for name in sorted(contract["columns"]))
        + " IN ACCESS SHARE MODE NOWAIT"
    )
    await owner.rows.heap_am.require_native_owner_storage_v1(connection)
    await baseline._require_raw_catalog_admission_v1(connection, combined, components)
    catalog = await connection.scalar(text(baseline.CATALOG_SQL))
    bootstrap._require_bootstrap_catalog17_v2(catalog, read_only="on")
    catalog_fields = (
        "head",
        "references",
        "toast",
        "entries",
        "dependencies",
        "shared_dependencies",
        "bootstrap",
        "actor_physical",
    )
    catalog_digest = baseline.sha(
        baseline.canonical({k: catalog[k] for k in catalog_fields})
    )
    layouts = await owner._layouts(
        connection, pins, expected_names=set(contract["columns"])
    )
    actual = await owner._state(connection, pins, layouts)
    actual.update(
        catalog_sha256=catalog_digest,
        legacy_reviewed_catalog_sha256=await owner._optional_legacy_catalog_pin(
            connection, pins
        ),
        local_sha256=await owner._local17(connection),
        old_projection=await owner._projection(
            connection, layouts, phase=owner.projection.OldColumnProjectionV1.ORIGINAL
        ),
        expected_projection=await owner._projection(
            connection,
            layouts,
            phase=owner.projection.OldColumnProjectionV1.AFTER_FIXED_0034,
        ),
    )
    _require(actual == before, "migration_fault_rollback_snapshot_changed")


async def _verify_persisted_state(owned, record, trace, head):
    _require_unknown_fixture(owned, record)
    _require(type(trace.before) is dict, "migration_fault_actual_before_missing")
    purpose = (
        owner._TransactionPurpose.READ_SOURCE17
        if head == "0017"
        else owner._TransactionPurpose.READ_TARGET55
    )
    remaining = (record.deadline_ns - time.monotonic_ns()) / 1_000_000_000
    async with asyncio.timeout(remaining), record.engine.connect() as connection:
        transaction = await owner._begin_reviewed(
            connection, record.pins, purpose=purpose
        )
        try:
            _require(
                tuple((await connection.execute(_GENERATION)).one())
                == (record.postmaster_started, "/run/data", record.cluster_name),
                "migration_fault_physical_generation_changed",
            )
            await owner.rows.heap_am.lock_native_owner_marker_v1(connection)
            if head == "0017":
                await _observe_rolled_back(connection, record.pins, trace.before)
            else:
                _require(
                    type(trace.final) is dict,
                    "migration_fault_real_commit_snapshot_missing",
                )
                observed = await owner._after(
                    connection, record.pins, trace.before, read_only=True
                )
                _require(
                    observed == trace.final,
                    "migration_fault_committed_snapshot_changed",
                )
        finally:
            await transaction.rollback()
    _require_unknown_fixture(owned, record)


async def run_migration_fault(resources, source, fault):
    """Execute one archive-bound expected fault in the fresh supervisor only."""
    _require(
        type(fault) is str and fault in _MIGRATION_FAULTS,
        "migration_fault_unknown_case",
    )
    phase, kind, journal_steps = _MIGRATION_FAULTS[fault]
    custody._linux()
    _require(
        type(resources) is custody.FreshCanonical17ResourcesV1
        and type(source) is dict
        and set(source) == {"archive", "commit", "tree", "manifest"}
        and custody.ROOT == Path("/run/resources/source")
        and Path(__file__).resolve()
        == custody.ROOT / "tests/native_pg3_migration_faults_v1.py"
        and sys.flags.isolated == 1
        and sys.gettrace() is None,
        "migration_fault_isolated_fresh_supervisor_required",
    )
    custody._verify_source(resources, source)
    head = "0055" if kind in {"commit", "readback"} else "0017"
    terminal, expected_error = {
        "rollback": ("rolled_back", owner.Retained0017UpgradeRefused),
        "null": ("rolled_back", owner.Retained0017UpgradeRefused),
        "commit": ("commit_unknown", owner.Retained0017UpgradeCommitUnknown),
        "readback": ("readback_required", owner.Retained0017UpgradeReadbackRequired),
    }[kind]
    archive = Path(resources.source_archive_file)
    async with (
        custody._create_owned_fresh_canonical17_cold_v1(resources, source) as fresh,
        custody._begin_owned_fresh_fixture_pg_v1(fresh) as (owned, pins),
    ):
        record = custody._record(owned)
        _require(
            record.origin is custody._Origin.FRESH_FIXTURE
            and record.preserved_apply_confirmed is False
            and record.phase is custody._Phase.READY
            and record.pins is pins,
            "migration_fault_fresh_write_lease_required",
        )
        trace = _Trace(owned, record, phase, kind)
        try:
            sys.settrace(trace.observe)
            await owner._exercise_owned_fresh_0017_to_0055_v1(
                owned, pins, source_archive_file=archive
            )
        except expected_error as error:
            _require(
                type(error) is expected_error,
                "migration_fault_wrong_terminal_error",
            )
        else:
            _require(False, "migration_fault_real_write_unexpectedly_succeeded")
        finally:
            sys.settrace(None)
        _require(
            trace.hits == 1 and (kind != "null" or trace.null_projection_refused),
            "migration_fault_intended_boundary_unobserved",
        )
        await _verify_persisted_state(owned, record, trace, head)
        try:
            await owner._exercise_owned_fresh_0017_to_0055_v1(
                owned, pins, source_archive_file=archive
            )
        except custody.RetainedBootstrapRefused as error:
            _require(
                type(error) is custody.RetainedBootstrapRefused,
                "migration_fault_wrong_repeat_refusal",
            )
        else:
            _require(False, "migration_fault_spent_lease_reapplied")
        _require_unknown_fixture(owned, record)

    completed = custody._COMPLETED_DATA.pop(id(owned), None)
    commit_attempts = int(head == "0055")
    _require(
        type(completed) is dict
        and completed["origin"] == custody._Origin.FRESH_FIXTURE.value
        and completed["phase_before_close"] == custody._Phase.UNKNOWN.value
        and completed["commit_attempts"] == commit_attempts
        and completed["journal_steps"] == journal_steps
        and completed["origin_sha256"] == record.origin_sha256
        and completed["system_identifier_sha256"] == record.system_identifier_sha256
        and all(
            completed[name] is True
            for name in (
                "cold_source_unchanged_verified",
                "distinct_working_copy_verified",
                "owned_server_fast_shutdown_verified",
            )
        ),
        "migration_fault_owned_cleanup_unverified",
    )
    return {
        "origin_sha256": completed["origin_sha256"],
        "system_identifier_sha256": completed["system_identifier_sha256"],
        "database_head": head,
        "terminal": terminal,
        "commit_attempts": commit_attempts,
        "fault_injection_verified": True,
        "persisted_state_verified": True,
        "cold_source_unchanged_verified": True,
        "distinct_working_copy_verified": True,
        "owned_server_fast_shutdown_verified": True,
        "repeat_write_refused": True,
        "canary_invocations": None,
    }
