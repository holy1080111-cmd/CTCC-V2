"""Separate source-owned revision0->1 negative Stop, never Arm or Stop clear.

Confirmed mutation remains blocked by the original-copy lineage prerequisite.
Read-only output, hashes and saved receipts are DATA, never write authority.
"""

from __future__ import annotations

import argparse
import asyncio
import copy
import io
import sys
from contextlib import redirect_stdout
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from pathlib import Path
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool

from scripts import native_owner_upgrade_0056_v1 as canonical
from scripts import retained0017_owner_upgrade_0055_v1 as owner
from scripts import retained0055_negative_stop_guard_v1 as guard
from scripts.evidence_json import read_evidence_json

SCHEMA = "ctcc.retained0055.negative_stop_reassertion.v1"
PINS_SCHEMA = "ctcc.retained0055.negative_stop_pins.v1"
CONFIRMATION = "REASSERT STORED STOP AT DB0055 REVISION ZERO"
ACTION = "retained0055_negative_stop_reassert_v1"
_CONTROL_SQL = text("""SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
 'id',id,'armed',armed,'emergency_stop',emergency_stop,'locked',locked,
 'restart_latch_required',restart_latch_required,'control_revision',control_revision,
 'lock_reasons',lock_reasons) ORDER BY id) FROM public.demo_automation_state""")
_CAS_SQL = text("""UPDATE public.demo_automation_state
 SET control_revision=1,lock_reasons=lock_reasons||'["emergency_stop_engaged"]'::pg_catalog.jsonb
 WHERE id=1 AND control_revision=0 AND armed IS FALSE AND emergency_stop IS TRUE
 AND locked IS TRUE AND restart_latch_required IS TRUE
 AND lock_reasons IS NOT DISTINCT FROM CAST(:old_reasons AS pg_catalog.jsonb)
 RETURNING control_revision""")
_INSERT_SQL = text("""INSERT INTO public.audit_logs
 (id,actor,action,resource_type,resource_id,"before","after",ip_address,occurred_at)
 VALUES(CAST(:operation_id AS pg_catalog.uuid),'source_owned_maintenance',
 'retained0055_negative_stop_reassert_v1','demo_automation_state','1',
 CAST(:before_json AS pg_catalog.jsonb),CAST(:after_json AS pg_catalog.jsonb),NULL,CURRENT_TIMESTAMP)
 RETURNING id::pg_catalog.text""")
_FRESH_JOURNAL_READBACK_SQL = text("""SELECT id::pg_catalog.text,action,occurred_at
 FROM public.audit_logs WHERE id=CAST(:operation_id AS pg_catalog.uuid) LIMIT 2""")
_ROLE_INVENTORY_SQL = text("""
WITH roles AS MATERIALIZED (
 SELECT oid,rolcanlogin,rolsuper,rolcreatedb,rolcreaterole,rolreplication,rolbypassrls
 FROM pg_catalog.pg_roles ORDER BY oid LIMIT 4097
), memberships AS MATERIALIZED (
 SELECT roleid,member FROM pg_catalog.pg_auth_members LIMIT 16385
), edges AS (
 SELECT roleid AS oid FROM memberships UNION ALL SELECT member FROM memberships
)
SELECT r.oid::bigint,r.rolcanlogin,r.rolsuper,
       (r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls),
       EXISTS(SELECT 1 FROM edges e WHERE e.oid=r.oid),
       pg_catalog.has_schema_privilege(r.oid,'public','CREATE'),
       pg_catalog.has_database_privilege(r.oid,pg_catalog.current_database(),'CREATE'),
       pg_catalog.has_database_privilege(r.oid,pg_catalog.current_database(),'CONNECT'),
       (SELECT pg_catalog.count(*) FROM memberships)
FROM roles r ORDER BY r.oid
""")


class NegativeStopRefused(ValueError):
    pass


class NegativeStopCommitUnknown(RuntimeError):
    def __init__(self, operation_id):
        super().__init__("retained0055_negative_stop_commit_unknown_do_not_retry")
        self.operation_id = operation_id


class NegativeStopReadbackRequired(RuntimeError):
    def __init__(self, operation_id):
        super().__init__("retained0055_negative_stop_committed_readback_required")
        self.operation_id = operation_id


def _need(value):
    if value is not True:
        raise NegativeStopRefused("retained0055_negative_stop_refused") from None


@dataclass(frozen=True, slots=True, repr=False)
class NegativeStopPinsV1:
    retained: canonical.OwnerUpgradePinsV1
    maintenance_settings_sha256: str
    reviewed_snapshot_sha256: str | None = None


class _Phase(Enum):
    READ = "readonly_negative_eligibility"
    WRITE = "one_negative_reassertion"


class _Projection(Enum):
    EXPECTED_CONTROL = "expected_revision1_and_one_appended_reason"
    ORIGINAL_AUDIT = "original_audit_rows_excluding_only_operation_uuid"
    NEW_JOURNAL = "exactly_one_new_operation_uuid"


def _prepare(pins, owner_dsn_file, ca_file, archive_file):
    _need(type(pins) is NegativeStopPinsV1)
    _need(type(pins.retained) is canonical.OwnerUpgradePinsV1)
    _need(pins.retained.route.database_head == "0055")
    _need(owner.original._digest(pins.maintenance_settings_sha256))
    _need(
        pins.reviewed_snapshot_sha256 is None
        or owner.original._digest(pins.reviewed_snapshot_sha256)
    )
    canonical._require_positive_private_file_v2(owner_dsn_file)
    return canonical._prepared(pins.retained, owner_dsn_file, ca_file, archive_file)


def _source(pins, archive_file):
    canonical._verify_reviewed_archive(pins.retained, archive_file)
    with redirect_stdout(io.StringIO()):
        scope = canonical.scopes.database0055_source_scope(canonical._SOURCE)
    _need(
        scope.actual_source_head in ("0056", "0057", "0058")
        and scope.database_target == "0055"
        and scope.manifest_sha256 == pins.retained.route.source_manifest_sha256
    )


def _inspection_pins_v1(pins):
    _need(type(pins) is NegativeStopPinsV1)
    inspection = owner._StoppedTarget55PinsV1(
        pins.retained, pins.maintenance_settings_sha256
    )
    owner._transaction_source_v1(inspection)
    return inspection


async def _begin(connection, pins, phase):
    _need(type(phase) is _Phase)
    inspection = _inspection_pins_v1(pins)
    probe = await connection.begin()
    try:
        await owner.rows.heap_am.require_native_owner_storage_v1(connection)
        await owner._maintenance(connection, inspection, before_settings=True)
    finally:
        await probe.rollback()
    transaction = await connection.begin()
    try:
        for statement in (
            canonical._OWNER_SETTINGS
            if phase is _Phase.WRITE
            else canonical._READBACK_SETTINGS
        ):
            await connection.exec_driver_sql(statement)
    except BaseException:
        await transaction.rollback()
        raise
    return transaction


async def _checked_control_audit_metadata_v1(connection, layouts, owner_oid):
    language_admission = text("SELECT " + owner.baseline._LANGUAGE_ADMISSION_SQL)
    _need(await connection.scalar(language_admission) is True)
    metadata = await connection.scalar(text(guard.CATALOG_SQL))
    return guard.require_control_audit_v1(metadata, layouts, owner_oid)


def _control(value, *, revision):
    _need(type(revision) is int and revision in (0, 1))
    keys = {
        "id",
        "armed",
        "emergency_stop",
        "locked",
        "restart_latch_required",
        "control_revision",
        "lock_reasons",
    }
    _need(
        type(value) is list
        and len(value) == 1
        and type(value[0]) is dict
        and set(value[0]) == keys
    )
    row = value[0]
    _need(type(row["id"]) is int and row["id"] == 1)
    _need(type(row["control_revision"]) is int and row["control_revision"] == revision)
    _need(
        row["armed"] is False
        and row["emergency_stop"]
        is row["locked"]
        is row["restart_latch_required"]
        is True
    )
    reasons = row["lock_reasons"]
    _need(
        type(reasons) is list
        and all(type(reason) is str and len(reason) > 0 for reason in reasons)
    )
    return row


async def _observe(connection, pins, phase):
    _need(type(phase) is _Phase)
    inspection = _inspection_pins_v1(pins)
    # Native bootstrap before the first head/row/deparser. The marker and all
    # source55 tables remain locked through the entire current observation.
    await owner.rows.heap_am.lock_native_owner_marker_v1(connection)
    await owner._actor(connection, inspection, "0055", read_only=phase is _Phase.READ)
    layouts = await owner._layouts(
        connection, inspection, expected_names=owner._target_tables()
    )
    await connection.exec_driver_sql(
        "LOCK TABLE "
        + ",".join('public."' + name + '"' for name in sorted(owner._target_tables()))
        + (
            " IN ACCESS EXCLUSIVE MODE NOWAIT"
            if phase is _Phase.WRITE
            else " IN ACCESS SHARE MODE NOWAIT"
        )
    )
    await owner.rows.heap_am.require_native_owner_storage_v1(connection)
    meta_sha = await _checked_control_audit_metadata_v1(
        connection, layouts, pins.retained.route.owner_oid
    )
    document = await connection.scalar(text(owner.target55.OWNER_CATALOG_SQL))
    observed = (
        owner.target55._observe_owner_repeatable_read_catalog_v1(document)
        if phase is _Phase.READ
        else owner.target55._observed(document, owner_mode=True, read_only="off")
    )
    _need(observed["native_definitions_sha256"] == owner.target55._required_baseline())
    _need(
        await owner._layouts(
            connection, inspection, expected_names=owner._target_tables()
        )
        == layouts
    )
    await owner._maintenance(connection, inspection, before_settings=False)
    state = await owner._state(connection, inspection, layouts)
    state["control"] = await connection.scalar(_CONTROL_SQL)
    state["legacy_control_audit_metadata_sha256"] = meta_sha
    return state


async def _read(engine, pins, *, expected_after_sha256=None, _custody=None):
    if expected_after_sha256 is not None:
        from scripts import retained_pg_bootstrap_custody_v1 as custody

        custody._guard()
    async with engine.connect() as connection:
        transaction = await _begin(connection, pins, _Phase.READ)
        try:
            if expected_after_sha256 is not None:
                actual = (
                    await connection.exec_driver_sql(
                        "SELECT pg_catalog.current_setting('default_transaction_read_only'), "
                        "pg_catalog.current_setting('transaction_read_only'), "
                        "pg_catalog.current_setting('transaction_isolation'), "
                        "pg_catalog.host(pg_catalog.inet_server_addr())"
                    )
                ).one()
                _need(tuple(actual) == ("on", "on", "repeatable read", "127.0.0.1"))
                await custody._read_maintenance_lock_profile_v1(connection)
                custody._guard()
                if _custody is not None:
                    await custody._replay_owned_connection_v1(_custody, connection)
                await owner._replay_stopped0055_continuity_v1(
                    connection,
                    _inspection_pins_v1(pins),
                    expected_after_sha256=expected_after_sha256,
                )
            return await _observe(connection, pins, _Phase.READ)
        finally:
            await transaction.rollback()


async def _stopped55_snapshot_v1(
    engine, pins, archive_file, *, expected_after_sha256, _custody=None
):
    _inspection_pins_v1(pins)
    _need(type(engine) is AsyncEngine and type(engine.pool) is NullPool)
    _need(owner.original._digest(expected_after_sha256))
    _source(pins, archive_file)
    args = {"expected_after_sha256": expected_after_sha256}
    if _custody is not None:
        args["_custody"] = _custody
    async with asyncio.timeout(300):
        before = await _read(engine, pins, **args)
        _control(before["control"], revision=0)
        _need(await _read(engine, pins, **args) == before)
    _source(pins, archive_file)
    snapshot = _digest(before)
    _need(
        pins.reviewed_snapshot_sha256 is None
        or pins.reviewed_snapshot_sha256 == snapshot
    )
    return before, snapshot


async def _plan_stopped_copy_v1(engine, pins, archive_file, *, expected_after_sha256):
    """Read the sealed target and negative Stop evidence twice. DATA only."""
    _before, snapshot = await _stopped55_snapshot_v1(
        engine, pins, archive_file, expected_after_sha256=expected_after_sha256
    )
    return {
        "schema": SCHEMA,
        "status": "READ_ONLY_STOPPED_COPY_NEGATIVE_ELIGIBILITY_DATA",
        "database_head": "0055",
        "control_revision": 0,
        "source_upgrade_after_sha256": expected_after_sha256,
        "snapshot_sha256": snapshot,
        "independent_readbacks": 2,
        "mutation_performed": False,
        "exchange_flat": None,
        "account_complete": False,
        "execution_authority": False,
    }


async def _role_inventory_v1(connection, owner_oid):
    """Use the same role predicates as the grant planner without guessing identities."""
    rows = tuple(tuple(row) for row in await connection.execute(_ROLE_INVENTORY_SQL))
    _need(1 <= len(rows) <= 4096)
    memberships = rows[0][-1]
    _need(type(memberships) is int and 0 <= memberships <= 16384)
    previous = 0
    owner_seen = False
    logins = potential = 0
    for row in rows:
        _need(
            len(row) == 9
            and type(row[0]) is int
            and previous < row[0] < 2**32
            and all(type(flag) is bool for flag in row[1:8])
            and type(row[8]) is int
            and row[8] == memberships
        )
        previous = row[0]
        if previous == owner_oid:
            _need(row[1] and row[2])
            owner_seen = True
        elif row[1]:
            logins += 1
            if row[2:8] == (False, False, False, False, False, True):
                potential += 1
    _need(owner_seen)
    return {
        "role_inventory_sha256": _digest(rows),
        "role_count": len(rows),
        "membership_count": memberships,
        "non_owner_login_count": logins,
        "potential_restricted_login_count": potential,
    }


async def _local_preconditions_v1(connection):
    """Report only counts and eligibility from the existing migration checks."""
    from scripts import native_owner_upgrade_0057_v1 as shared

    document = await shared._read_local(connection)
    controls = document["controls"]
    counts = document["counts"]
    _need(type(controls) is list and len(controls) <= 4096)
    _need(
        type(counts) is dict
        and set(counts) == set(shared._COUNTS)
        and all(type(value) is int and value >= 0 for value in counts.values())
    )
    try:
        shared._validate_local(document)
    except shared.OwnerProfileUpgrade0057Refused:
        verified = False
    else:
        verified = True
    return {
        "account_control_count": len(controls),
        "unresolved_local_counts": counts,
        "local_upgrade_preconditions_verified": verified,
    }


async def observe_stopped_revision_one_v1(
    engine, pins, archive_file, *, expected_after_sha256, expected_lock_profile_sha256
) -> dict:
    """Observe an isolated descendant of the sealed post-Stop copy. DATA only."""
    from scripts import retained_pg_bootstrap_custody_v1 as custody

    custody._guard()
    _inspection_pins_v1(pins)
    _need(type(engine) is AsyncEngine and type(engine.pool) is NullPool)
    _need(pins.reviewed_snapshot_sha256 is None)
    _need(owner.original._digest(expected_after_sha256))
    _need(owner.original._digest(expected_lock_profile_sha256))
    _source(pins, archive_file)
    observations = []
    async with asyncio.timeout(300):
        for _ in range(2):
            custody._guard()
            async with engine.connect() as connection:
                transaction = await _begin(connection, pins, _Phase.READ)
                try:
                    settings = await connection.exec_driver_sql(
                        "SELECT pg_catalog.current_setting('default_transaction_read_only'), "
                        "pg_catalog.current_setting('transaction_read_only'), "
                        "pg_catalog.current_setting('transaction_isolation'), "
                        "pg_catalog.host(pg_catalog.inet_server_addr())"
                    )
                    _need(
                        tuple(settings.one())
                        == ("on", "on", "repeatable read", "127.0.0.1")
                    )
                    _need(
                        await custody._read_maintenance_lock_profile_v1(connection)
                        == expected_lock_profile_sha256
                    )
                    custody._guard()
                    # Bound both catalog sets before _observe hashes the full
                    # cluster role state in this same repeatable-read snapshot.
                    roles = await _role_inventory_v1(
                        connection, pins.retained.route.owner_oid
                    )
                    # The owner-mode catalog rejects non-owner table grants.
                    snapshot = await _observe(connection, pins, _Phase.READ)
                    control = _control(snapshot["control"], revision=1)
                    _need(control["lock_reasons"][-1:] == [guard.REASON])
                    _need(_digest(snapshot) == expected_after_sha256)
                    local = await _local_preconditions_v1(connection)
                    observations.append((snapshot, roles, local))
                finally:
                    await transaction.rollback()
    _need(observations[0] == observations[1])
    custody._guard()
    _source(pins, archive_file)
    snapshot, roles, local = observations[0]
    return {
        "schema": "ctcc.retained0055.stopped_role_inventory.v1",
        "status": "STOPPED0055_ROLE_INVENTORY_VERIFIED",
        "database_head": "0055",
        "control_revision": 1,
        "after_snapshot_sha256": expected_after_sha256,
        "roles_sha256": snapshot["roles_sha256"],
        **roles,
        **local,
        "owner_only_table_grants_verified": True,
        "independent_readbacks": 2,
        "commit_attempts": 0,
        "mutation_performed": False,
        "schema_upgrade_authorized": False,
        "execution_authority": False,
    }


async def _rehearsal_snapshot_v1(engine, pins, *, expected_after_sha256):
    """Verify the local Stop and existing data before and after temporary grants."""
    from scripts import native_owner_upgrade_0057_v1 as shared
    from scripts import retained_pg_bootstrap_custody_v1 as custody

    custody._guard()
    inspection = _inspection_pins_v1(pins)
    async with engine.connect() as connection:
        transaction = await _begin(connection, pins, _Phase.READ)
        try:
            await owner.rows.heap_am.lock_native_owner_marker_v1(connection)
            await owner._actor(connection, inspection, "0055", read_only=True)
            layouts = await owner._layouts(
                connection, inspection, expected_names=owner._target_tables()
            )
            await connection.exec_driver_sql(
                "LOCK TABLE "
                + ",".join(
                    'public."' + name + '"' for name in sorted(owner._target_tables())
                )
                + " IN ACCESS SHARE MODE NOWAIT"
            )
            await owner.rows.heap_am.require_native_owner_storage_v1(connection)
            await owner._maintenance(connection, inspection, before_settings=False)
            snapshot = await owner._state(connection, inspection, layouts)
            snapshot["control"] = await connection.scalar(_CONTROL_SQL)
            _need(
                _control(snapshot["control"], revision=1)["lock_reasons"][-1:]
                == [guard.REASON]
            )
            document = await shared._read_local(connection)
            if document["controls"]:
                shared._validate_local(document)
            else:
                shared._validate_missing_account_stop(document)
            if expected_after_sha256 is not None:
                snapshot[
                    "legacy_control_audit_metadata_sha256"
                ] = await _checked_control_audit_metadata_v1(
                    connection, layouts, pins.retained.route.owner_oid
                )
                _need(_digest(snapshot) == expected_after_sha256)
            return layouts, snapshot
        finally:
            await transaction.rollback()


def _require_rehearsal_inventory_v1(inventory):
    from scripts import native_owner_upgrade_0057_v1 as shared
    from scripts import retained_pg_bootstrap_custody_v1 as custody

    _need(type(inventory) is dict)
    _need(
        inventory["status"] == custody._STOPPED55_ROLE_STATUS
        and inventory["database_head"] == "0055"
        and inventory["control_revision"] == 1
        and inventory["non_owner_login_count"] == 0
        and inventory["potential_restricted_login_count"] == 0
        and inventory["owner_only_table_grants_verified"] is True
        and inventory["mutation_performed"] is False
        and inventory["execution_authority"] is False
        and inventory["schema_upgrade_authorized"] is False
        and inventory["commit_attempts"] == 0
        and inventory["independent_readbacks"] == 2
        and owner.original._digest(inventory["after_snapshot_sha256"])
        and owner.original._digest(inventory["role_inventory_sha256"])
    )
    shared._validate_activity_counts({"counts": inventory["unresolved_local_counts"]})


async def _verify_rehearsal_owner_v1(
    admin, pins, runtime, archive, context, owner_password, namespaces
):
    """Switch the private copy to SCRAM and exercise the real owner preflight."""
    import os
    import re
    import secrets

    import asyncpg

    from scripts import retained_pg_bootstrap_custody_v1 as custody

    custody._guard()
    custody._require_rehearsal_tmpfs(Path("/run"))
    _need(custody._namespaces() == namespaces)
    _need(
        type(runtime) is type(Path())
        and re.fullmatch(
            r"/run/operations/ctcc-stopped0055-readonly-[a-f0-9]{32}/runtime",
            str(runtime),
        )
        is not None
        and runtime.resolve(strict=True) == runtime
        and runtime.stat().st_dev == Path("/run").stat().st_dev
    )
    route = pins.retained.route
    hba = runtime / "hba.conf"
    original = custody._private_bytes(hba, 4096, owner=70)
    owner_rule = f"hostssl {route.database} {route.owner} 127.0.0.1/32 trust\n".encode(
        "ascii"
    )
    _need(original.startswith(owner_rule) and original.count(b"trust") == 1)
    locked = original.replace(
        owner_rule, owner_rule.replace(b"trust", b"scram-sha-256")
    )
    replacement = runtime / "hba-rehearsal.conf"
    custody._write_private(replacement, locked, uid=70, gid=70)
    async with admin.connect() as connection:
        _need(
            await connection.scalar(
                text("SELECT pg_catalog.current_setting('hba_file')")
            )
            == "/run/hba.conf"
        )
        loaded = text("SELECT pg_catalog.pg_conf_load_time()")
        previous = await connection.scalar(loaded)
        _need(type(previous) is datetime)
        os.replace(replacement, hba)
        _need(custody._private_bytes(hba, 4096, owner=70) == locked)
        _need(
            await connection.scalar(text("SELECT pg_catalog.pg_reload_conf()")) is True
        )
        async with asyncio.timeout(5):
            while await connection.scalar(loaded) <= previous:
                await asyncio.sleep(0.025)
        # A fresh login must reject a wrong password even if the reload was partial.
        try:
            invalid = await asyncpg.connect(
                host=route.host,
                port=route.port,
                user=route.owner,
                database=route.database,
                password=secrets.token_urlsafe(48),
                ssl=context,
                timeout=5,
            )
        except asyncpg.InvalidPasswordError:
            pass
        else:
            await invalid.close()
            _need(False)
    _need(custody._namespaces() == namespaces)
    owner_dsn = Path("/run/operations/rehearsal-owner.private")
    ca = Path("/run/resources/ca.pem")
    url = admin.url.set(password=owner_password)
    custody._write_private(
        owner_dsn, url.render_as_string(hide_password=False).encode("ascii")
    )
    canonical._require_positive_private_file_v2(owner_dsn)
    prepared = canonical._prepared(pins.retained, owner_dsn, ca, archive)[0]
    _need(prepared.url == url)
    prior = await canonical.preflight_owner_route_0056_v1(
        route, owner_dsn_file=owner_dsn, ca_file=ca
    )
    canonical._checked_preflight(prior, prepared, route)
    _need(custody._private_bytes(hba, 4096, owner=70) == locked)
    custody._guard()
    return create_async_engine(
        prepared.url,
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={
            "ssl": prepared.tls,
            "timeout": 10,
            "server_settings": dict(owner._STARTUP_SETTINGS),
        },
    )


async def _rehearse_restricted_grants_v1(
    engine, pins, archive, context, inventory, namespaces, *, runtime, workspace=False
):
    """Private native child only. Never return a credential or a reusable authorization."""
    import secrets
    import ssl
    from contextlib import AsyncExitStack

    from sqlalchemy.ext.asyncio import async_sessionmaker

    from scripts import provision_native_roles_v1 as provision
    from scripts import retained_pg_bootstrap_custody_v1 as custody
    from scripts.paper58_container_provision_database_v1 import _scram_verifier

    custody._guard()
    custody._require_rehearsal_tmpfs(Path("/run"))
    _need(Path(__file__).resolve().parents[1] == Path("/run/resources/source"))
    _need(custody._namespaces() == namespaces)
    _need(type(engine) is AsyncEngine and type(engine.pool) is NullPool)
    route = pins.retained.route
    _need(
        engine.url.drivername == "postgresql+asyncpg"
        and engine.url.username == route.owner
        and engine.url.password is None
        and not engine.url.query
        and (engine.url.host, engine.url.port, engine.url.database)
        == ("127.0.0.1", custody.PORT, route.database)
        and type(context) is ssl.SSLContext
        and context.check_hostname is True
        and context.verify_mode == ssl.CERT_REQUIRED
        and context.minimum_version >= ssl.TLSVersion.TLSv1_2
    )
    _require_rehearsal_inventory_v1(inventory)
    _source(pins, archive)
    layouts, before = await _rehearsal_snapshot_v1(
        engine, pins, expected_after_sha256=inventory["after_snapshot_sha256"]
    )
    _need(type(workspace) is bool)
    names = custody._WORKSPACE_LOGINS if workspace else custody._REHEARSAL_LOGINS
    arguments = dict(zip(("writer", "custody", "frame_reader"), names, strict=True))
    passwords = tuple(secrets.token_urlsafe(48) for _ in names)
    owner_password = secrets.token_urlsafe(48)
    async with AsyncExitStack() as stack:
        engines = []
        for url in (
            engine.url,
            *(
                engine.url.set(username=name, password=password)
                for name, password in zip(names, passwords, strict=True)
            ),
        ):
            channel = create_async_engine(
                url,
                poolclass=NullPool,
                hide_parameters=True,
                connect_args={
                    "ssl": context,
                    "timeout": 10,
                    "server_settings": {"default_transaction_read_only": "off"},
                },
            )
            stack.push_async_callback(channel.dispose)
            engines.append(channel)
        admin, writer, carrier, frame = engines
        custody._guard()
        _need(custody._namespaces() == namespaces)
        async with admin.begin() as connection:
            for setting in canonical._OWNER_SETTINGS:
                await connection.exec_driver_sql(setting)
            await connection.execute(canonical._OWNER_LOCK)
            await owner._actor(
                connection, _inspection_pins_v1(pins), "0055", read_only=False
            )
            await owner._maintenance(
                connection, _inspection_pins_v1(pins), before_settings=False
            )
            roles = await _role_inventory_v1(connection, route.owner_oid)
            _need(
                roles["role_inventory_sha256"] == inventory["role_inventory_sha256"]
                and roles["non_owner_login_count"] == 0
            )
            for statement in (
                "SET LOCAL log_statement='none'",
                "SET LOCAL log_min_messages='panic'",
                "SET LOCAL log_min_error_statement='panic'",
                "SET LOCAL log_parameter_max_length=0",
                "SET LOCAL log_parameter_max_length_on_error=0",
                "CREATE TEMP TABLE rehearsal_roles(name text, verifier text) ON COMMIT DROP",
            ):
                await connection.exec_driver_sql(statement)
            await connection.execute(
                text("INSERT INTO pg_temp.rehearsal_roles VALUES (:name,:verifier)"),
                [
                    {"name": name, "verifier": _scram_verifier(password)}
                    for name, password in zip(
                        (route.owner, *names), (owner_password, *passwords), strict=True
                    )
                ],
            )
            await connection.exec_driver_sql("""
                DO $roles$
                DECLARE login_row record;
                BEGIN
                  FOR login_row IN SELECT name, verifier FROM pg_temp.rehearsal_roles ORDER BY name LOOP
                    IF login_row.name = current_user THEN
                      EXECUTE pg_catalog.format('ALTER ROLE %I PASSWORD %L',
                        login_row.name, login_row.verifier);
                      CONTINUE;
                    END IF;
                    EXECUTE pg_catalog.format(
                      'CREATE ROLE %I LOGIN NOSUPERUSER NOINHERIT NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L',
                      login_row.name, login_row.verifier);
                    EXECUTE pg_catalog.format('GRANT CONNECT ON DATABASE %I TO %I',
                      pg_catalog.current_database(), login_row.name);
                  END LOOP;
                END $roles$
            """)
            role_oids = await provision.core._roles(connection, names, route.owner_oid)
        async with admin.connect() as connection:
            core = await provision.core.provision_current55_core_grants(
                connection, **arguments
            )
        async with admin.connect() as connection, writer.connect() as actor:
            account = await provision.account.provision_current55_native_account_source_acl_v1(
                connection, actor, **arguments
            )
        async with admin.connect() as connection, writer.connect() as actor:
            lifecycle = (
                await provision.lifecycle.provision_current55_native_lifecycle_acl_v1(
                    connection, actor, **arguments
                )
            )
        grants = [core["grants"], account["delta_grants"], lifecycle["delta_grants"]]
        _need(grants == [28, 11, 3])
        _need(
            all(
                item["database_head"] == "0055" and item["execution_authority"] is False
                for item in (core, account, lifecycle)
            )
        )
        selected = provision.ConfiguredNativeDemoFactoriesV2(
            *(
                async_sessionmaker(item, autoflush=False, expire_on_commit=False)
                for item in (writer, carrier, frame)
            ),
            carrier,
            frame,
        )
        authenticated = await _verify_rehearsal_owner_v1(
            admin, pins, runtime, archive, context, owner_password, namespaces
        )
        stack.push_async_callback(authenticated.dispose)
        for _ in range(2):
            custody._guard()
            _need(custody._namespaces() == namespaces)
            checked = await provision.verify_selected_native_roles_v1(selected)
            _need(
                checked["database_head"] == "0055"
                and checked["execution_authority"] is False
            )
            _need(
                all(
                    checked[key] is True
                    for key in (
                        "writer_seal_verified",
                        "custody_deployment_verified",
                        "frame_pair_verified",
                        "server_identity_stable",
                    )
                )
            )
            current_layouts, current = await _rehearsal_snapshot_v1(
                authenticated, pins, expected_after_sha256=None
            )
            _need(current_layouts == layouts)
            _need(
                all(
                    current[key] == before[key]
                    for key in current
                    if key not in ("acl", "roles_sha256")
                )
            )
            _need(current["roles_sha256"] != before["roles_sha256"])
        if workspace:
            from dataclasses import asdict

            from scripts.native_owner_route_preflight_0056_v1 import _private_owner_url

            private = Path("/run/operations")
            reviewed = {
                "schema": "ctcc.native_owner_0056.reviewed_upgrade_inputs.v2",
                **asdict(pins.retained),
                "role_names": list(names),
                "role_oids": [role_oids[name] for name in names],
            }
            raw = custody._canonical(reviewed)
            path = private / "reviewed-pins.json"
            custody._write_private(path, raw)
            approved = canonical._load_upgrade_pins_v2(path, custody._sha(raw))
            _need(approved.role_names == names and approved.route == route)
            for label, actor in zip(
                ("writer", "custody", "frame-reader"), engines[1:], strict=True
            ):
                dsn = private / (label + ".private")
                custody._write_private(
                    dsn, actor.url.render_as_string(hide_password=False).encode("ascii")
                )
                canonical._require_positive_private_file_v2(dsn)
                _need(_private_owner_url(dsn) == actor.url)
    _source(pins, archive)
    return {
        **inventory,
        "schema": "ctcc.retained0055.stopped_workspace.v1"
        if workspace
        else "ctcc.retained0055.stopped_role_rehearsal.v1",
        "status": custody._WORKSPACE_STATUS
        if workspace
        else custody._STOPPED55_REHEARSAL_STATUS,
        "grants": grants,
        "restricted_logins_verified": 3,
        "retained_rows_unchanged_verified": True,
        "post_grant_readbacks": 2,
        "authenticated_owner_readbacks": 2,
        "wrong_owner_password_refused": True,
        "owner_trust_removed": True,
        "mutation_performed": True,
        "commit_attempts": 4,
        "disposable_copy_only": not workspace,
    }


def _projection_sql(layouts, phase):
    _need(type(phase) is _Projection)
    name = guard.STATE if phase is _Projection.EXPECTED_CONTROL else guard.AUDIT
    matches = [columns for actual, _oid, _kind, columns in layouts if actual == name]
    _need(len(matches) == 1)
    columns = [column[0] for column in matches[0]]
    original = 'public."' + name + '" r'
    if phase is _Projection.EXPECTED_CONTROL:
        expressions = []
        for column in columns:
            value = 's."' + column + '"'
            if column == "control_revision":
                value += "+1"
            elif column == "lock_reasons":
                value += "||'[\"emergency_stop_engaged\"]'::pg_catalog.jsonb"
            expressions.append(value + ' AS "' + column + '"')
        replacement = (
            "(SELECT " + ",".join(expressions) + ' FROM public."' + name + '" s) r'
        )
    else:
        operator = "<>" if phase is _Projection.ORIGINAL_AUDIT else "="
        replacement = (
            "(SELECT "
            + ",".join('s."' + column + '"' for column in columns)
            + ' FROM public."'
            + name
            + '" s WHERE s.id'
            + operator
            + "CAST(:operation_id AS pg_catalog.uuid)) r"
        )
    statements = owner.rows.row_multiset_sql_v2(name, columns)
    _need(all(str(statement).count(original) == 1 for statement in statements))
    # Substitute only this fixed source template's FROM relation. The common
    # SQL-null bitmap, duplicate-row encoding and C ordering stay identical.
    return tuple(
        text(str(statement).replace(original, replacement)) for statement in statements
    )


async def _project(connection, layouts, phase, operation_id=None):
    size, digest = _projection_sql(layouts, phase)
    parameters = {} if operation_id is None else {"operation_id": operation_id}
    count, capacity = tuple((await connection.execute(size, parameters)).one())
    _need(type(count) is int and 0 <= count <= owner.original.MAX_ROWS)
    _need(type(capacity) is int and 0 <= capacity <= owner.original.MAX_TABLE_BYTES)
    sha = await connection.scalar(digest, parameters)
    _need(owner.original._digest(sha))
    return count, sha


def _digest(value):
    return owner.baseline.sha(owner.baseline.canonical(value))


def _expected_rows(before, expected_control):
    rows = copy.deepcopy(before["rows"])
    _need(sum(row[0] == guard.STATE for row in rows) == 1)
    for row in rows:
        if row[0] == guard.STATE:
            _need(row[1] == expected_control[0] == 1)
            row[2] = expected_control[1]
    return rows


async def _verify_delta(
    connection, before, after, expected_control, operation_id, journal
):
    _need(set(before) == set(after))
    for field in before:
        if field not in ("rows", "control"):
            _need(before[field] == after[field])
    old = {row[0]: row for row in before["rows"]}
    new = {row[0]: row for row in after["rows"]}
    _need(
        len(old) == len(before["rows"])
        and len(new) == len(after["rows"])
        and set(old) == set(new)
    )
    for name, value in old.items():
        if name == guard.STATE:
            _need(tuple(new[name][1:]) == expected_control)
        elif name == guard.AUDIT:
            _need(new[name][1] == value[1] + 1)
            _need(
                await _project(
                    connection,
                    after["row_layouts"],
                    _Projection.ORIGINAL_AUDIT,
                    operation_id,
                )
                == tuple(value[1:])
            )
        else:
            _need(new[name] == value)
    old_control = _control(before["control"], revision=0)
    actual = _control(after["control"], revision=1)
    expected = copy.deepcopy(old_control)
    expected["control_revision"] = 1
    expected["lock_reasons"] = old_control["lock_reasons"] + [guard.REASON]
    _need(actual == expected)
    _need(
        await _project(
            connection, after["row_layouts"], _Projection.NEW_JOURNAL, operation_id
        )
        == journal
    )


async def _write_once(engine, pins, archive_file, before, *, _custody=None):
    if _custody is None:
        owner._require_apply_lineage()
        operation_id = uuid4()
    else:
        from scripts import retained_pg_bootstrap_custody_v1 as custody

        operation_id = custody._claim_stopped55_negative_v1(
            _custody, engine, pins, _digest(before)
        )
    attempted = committed = False
    try:
        async with engine.connect() as connection:
            transaction = await _begin(connection, pins, _Phase.WRITE)
            try:
                await owner.rows.heap_am.require_native_owner_storage_v1(connection)
                await connection.execute(canonical._OWNER_LOCK)
                _need(
                    await connection.scalar(
                        text("SELECT pg_catalog.pg_try_advisory_xact_lock(1680010)")
                    )
                    is True
                )
                await connection.exec_driver_sql(canonical._LOCK_REVISION)
                current = await _observe(connection, pins, _Phase.WRITE)
                _need(current == before)
                control = _control(current["control"], revision=0)
                expected_control = await _project(
                    connection, current["row_layouts"], _Projection.EXPECTED_CONTROL
                )
                _need(expected_control[0] == 1)
                _source(pins, archive_file)
                before_json = {
                    "schema": SCHEMA,
                    "purpose": "negative_stop_reassertion_not_human_arm_or_clear",
                    "source_commit": pins.retained.source_commit,
                    "source_tree": pins.retained.source_tree,
                    "before_snapshot_sha256": _digest(before),
                    "before_rows_sha256": _digest(before["rows"]),
                    "control_revision": 0,
                    "execution_authority": False,
                }
                after_json = {
                    "schema": SCHEMA,
                    "expected_retained_rows_sha256": _digest(
                        _expected_rows(before, expected_control)
                    ),
                    "expected_control_table_sha256": expected_control[1],
                    "control_revision": 1,
                    "reason_appended": guard.REASON,
                    "execution_authority": False,
                }
                if _custody is not None:
                    await custody._replay_owned_connection_v1(_custody, connection)
                actual_id = await connection.scalar(
                    _INSERT_SQL,
                    {
                        "operation_id": operation_id,
                        "before_json": owner.baseline.canonical(before_json).decode(
                            "ascii"
                        ),
                        "after_json": owner.baseline.canonical(after_json).decode(
                            "ascii"
                        ),
                    },
                )
                _need(type(actual_id) is str and actual_id == str(operation_id))
                journal = await _project(
                    connection,
                    current["row_layouts"],
                    _Projection.NEW_JOURNAL,
                    operation_id,
                )
                _need(journal[0] == 1)
                revision = await connection.scalar(
                    _CAS_SQL,
                    {
                        "old_reasons": owner.baseline.canonical(
                            control["lock_reasons"]
                        ).decode("ascii")
                    },
                )
                _need(type(revision) is int and revision == 1)
                final = await _observe(connection, pins, _Phase.WRITE)
                await _verify_delta(
                    connection, before, final, expected_control, operation_id, journal
                )
                _source(pins, archive_file)
                if _custody is not None:
                    await custody._replay_owned_connection_v1(_custody, connection)
                _need(
                    asyncio.current_task() is not None
                    and not asyncio.current_task().cancelling()
                )
                if _custody is not None:
                    custody._advance_stopped55_negative_v1(
                        _custody, custody._Phase.COMMIT_ATTEMPTED
                    )
                attempted = True
                await transaction.commit()
                committed = True
                if _custody is not None:
                    custody._advance_stopped55_negative_v1(
                        _custody, custody._Phase.READBACK_ONLY
                    )
                return operation_id, expected_control, journal, final
            except BaseException:
                if not attempted:
                    await transaction.rollback()
                raise
    except BaseException:  # noqa: BLE001 -- redact failures/cancellation after the monotone commit boundary.
        if _custody is not None:
            custody._mark_owned_unknown_v1(_custody)
        if committed:
            raise NegativeStopReadbackRequired(operation_id) from None
        if attempted:
            raise NegativeStopCommitUnknown(operation_id) from None
        raise NegativeStopRefused("retained0055_negative_stop_refused") from None


async def _verify_fresh_journal_uuid_utc(connection, operation):
    identifier, action, occurred_at = (
        await connection.execute(
            _FRESH_JOURNAL_READBACK_SQL, {"operation_id": str(operation)}
        )
    ).one()
    _need(identifier == str(operation) and action == ACTION)
    _need(type(occurred_at) is datetime and occurred_at.utcoffset() == timedelta(0))


def _verify_fresh_reapplication_refused(custody, lease, engine, pins, value):
    # This proves the live capability is spent without opening another session.
    custody._guard()
    _need(
        custody._record(lease) is value
        and value.phase is custody._Phase.READBACK_ONLY
        and value.commit_attempts == 1
        and value.engine is engine
        and value.pins is pins
    )
    try:
        custody._require_stopped55_negative_v1(lease, engine, pins)
    except custody.RetainedBootstrapRefused as error:
        _need(type(error) is custody.RetainedBootstrapRefused)
    else:
        _need(False)


async def _run_owned_stopped55_negative_v1(
    lease,
    engine,
    pins,
    archive_file,
    *,
    expected_after_sha256,
    verify_fresh_fixture_journal: bool = False,
):
    from scripts import retained_pg_bootstrap_custody_v1 as custody

    _need(type(verify_fresh_fixture_journal) is bool)
    value = custody._require_stopped55_negative_v1(lease, engine, pins)
    expected_origin = (
        custody._Origin.FRESH_STOPPED55_NEGATIVE
        if verify_fresh_fixture_journal
        else custody._Origin.STOPPED55_NEGATIVE
    )
    _need(value.origin is expected_origin)
    _need(owner.original._digest(pins.reviewed_snapshot_sha256))
    before, before_sha = await _stopped55_snapshot_v1(
        engine,
        pins,
        archive_file,
        expected_after_sha256=expected_after_sha256,
        _custody=lease,
    )
    operation, expected_control, journal, final = await _write_once(
        engine, pins, archive_file, before, _custody=lease
    )
    try:
        for readback in range(2):
            _source(pins, archive_file)
            async with engine.connect() as connection:
                transaction = await _begin(connection, pins, _Phase.READ)
                try:
                    await custody._replay_owned_connection_v1(lease, connection)
                    actual = await _observe(connection, pins, _Phase.READ)
                    _need(actual == final)
                    await _verify_delta(
                        connection, before, actual, expected_control, operation, journal
                    )
                    if verify_fresh_fixture_journal and readback == 1:
                        await _verify_fresh_journal_uuid_utc(connection, operation)
                finally:
                    await transaction.rollback()
        if verify_fresh_fixture_journal:
            _verify_fresh_reapplication_refused(custody, lease, engine, pins, value)
    except BaseException:  # noqa: BLE001 -- no future write after acknowledged commit.
        custody._mark_owned_unknown_v1(lease)
        raise NegativeStopReadbackRequired(operation) from None
    result = {
        "schema": SCHEMA,
        "status": "COMMITTED_NEGATIVE_STOP_READBACK_VERIFIED",
        "operation_id": str(operation),
        "database_head": "0055",
        "control_revision": 1,
        "armed": False,
        "emergency_stop": True,
        "restart_latch_required": True,
        "independent_readbacks": 2,
        "before_snapshot_sha256": before_sha,
        "after_snapshot_sha256": _digest(final),
        "old_rows_preserved_except_declared_control_delta": True,
        "new_journal_rows": 1,
        "schema_upgrade_authorized": False,
        "full_schema0055_verified": False,
        "human_arm_or_clear_authorization": False,
        "exchange_flat": None,
        "account_complete": False,
        "execution_authority": False,
    }
    if verify_fresh_fixture_journal:
        result["verified_journal_uuid_utc"] = True
        result["same_scope_reapplication_refused"] = True
    return result


async def reassert_retained_owner_0055_stop_v1(
    pins, *, owner_dsn_file, ca_file, archive_file, confirmation=None
):
    _need(confirmation is None or confirmation == CONFIRMATION)
    if confirmation is not None:
        owner._require_apply_lineage()
    prepared = _prepare(pins, owner_dsn_file, ca_file, archive_file)
    engine = create_async_engine(
        prepared[0].url,
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={
            "ssl": prepared[0].tls,
            "timeout": 10,
            "server_settings": dict(owner._STARTUP_SETTINGS),
        },
    )
    committed = False
    operation_id = None
    try:
        async with asyncio.timeout(300):
            before = await _read(engine, pins)
            _control(before["control"], revision=0)
            _need(await _read(engine, pins) == before)
            _source(pins, archive_file)
            if confirmation is None:
                return {
                    "schema": SCHEMA,
                    "status": "READ_ONLY_NEGATIVE_ELIGIBILITY_DATA",
                    "snapshot_sha256": _digest(before),
                    "mutation_performed": False,
                    "exchange_flat": None,
                    "execution_authority": False,
                }
            _need(
                owner.original._digest(pins.reviewed_snapshot_sha256)
                and _digest(before) == pins.reviewed_snapshot_sha256
            )
            operation_id, expected_control, journal, final = await _write_once(
                engine, pins, archive_file, before
            )
            committed = True
            for _ in range(2):
                _prepare(pins, owner_dsn_file, ca_file, archive_file)
                async with engine.connect() as connection:
                    transaction = await _begin(connection, pins, _Phase.READ)
                    try:
                        actual = await _observe(connection, pins, _Phase.READ)
                        _need(actual == final)
                        await _verify_delta(
                            connection,
                            before,
                            actual,
                            expected_control,
                            operation_id,
                            journal,
                        )
                    finally:
                        await transaction.rollback()
            return {
                "schema": SCHEMA,
                "status": "COMMITTED_NEGATIVE_STOP_READBACK_VERIFIED",
                "operation_id": str(operation_id),
                "database_head": "0055",
                "control_revision": 1,
                "armed": False,
                "emergency_stop": True,
                "restart_latch_required": True,
                "independent_readbacks": 2,
                "old_rows_preserved_except_declared_control_delta": True,
                "new_journal_rows": 1,
                "schema_upgrade_authorized": False,
                "full_schema0055_verified": False,
                "human_arm_or_clear_authorization": False,
                "exchange_flat": None,
                "account_complete": False,
                "execution_authority": False,
            }
    except (NegativeStopCommitUnknown, NegativeStopReadbackRequired):
        raise
    except BaseException:  # noqa: BLE001 -- preserve unknown/committed classifications without driver values.
        if committed:
            raise NegativeStopReadbackRequired(operation_id) from None
        raise NegativeStopRefused("retained0055_negative_stop_refused") from None
    finally:
        failed = sys.exc_info()[0] is not None
        try:
            await engine.dispose()
        except BaseException:  # noqa: BLE001 -- cleanup cannot replace an existing unknown result.
            if not failed:
                if committed:
                    raise NegativeStopReadbackRequired(operation_id) from None
                raise NegativeStopRefused(
                    "retained0055_negative_stop_cleanup_refused"
                ) from None


class _PrivateParser(argparse.ArgumentParser):
    def error(self, _message):
        raise NegativeStopRefused(
            "retained0055_negative_stop_private_arguments_refused"
        ) from None


def _pins(path, digest):
    canonical._require_positive_private_file_v2(path)
    raw = owner._read_bounded_regular_file_v1(path, 65536)
    _need(owner.original._digest(digest) and owner.baseline.sha(raw) == digest)
    data = read_evidence_json(raw)
    _need(
        type(data) is dict
        and set(data)
        == {
            "schema",
            "retained",
            "maintenance_settings_sha256",
            "reviewed_snapshot_sha256",
        }
        and data["schema"] == PINS_SCHEMA
    )
    retained = data["retained"]
    _need(
        type(retained) is dict
        and set(retained)
        == {"source_commit", "source_tree", "source_archive_sha256", "route"}
    )
    route = retained["route"]
    _need(
        type(route) is dict
        and set(route) == set(canonical.OwnerRoutePinsV1.__dataclass_fields__)
    )
    return NegativeStopPinsV1(
        canonical.OwnerUpgradePinsV1(
            **{**retained, "route": canonical.OwnerRoutePinsV1(**route)}
        ),
        data["maintenance_settings_sha256"],
        data["reviewed_snapshot_sha256"],
    )


def main(arguments=None):
    try:
        parser = _PrivateParser()
        for name in ("pins-file", "owner-dsn-file", "ca-file", "archive-file"):
            parser.add_argument("--" + name, type=Path, required=True)
        parser.add_argument("--pins-sha256", required=True)
        parser.add_argument("--confirm")
        args = parser.parse_args(arguments)
        with redirect_stdout(io.StringIO()):
            result = asyncio.run(
                reassert_retained_owner_0055_stop_v1(
                    _pins(args.pins_file, args.pins_sha256),
                    owner_dsn_file=args.owner_dsn_file,
                    ca_file=args.ca_file,
                    archive_file=args.archive_file,
                    confirmation=args.confirm,
                )
            )
        print(owner.baseline.canonical(result).decode("ascii"))
        return 0
    except (NegativeStopCommitUnknown, NegativeStopReadbackRequired) as error:
        print(
            owner.baseline.canonical(
                {
                    "status": "COMMIT_UNKNOWN_DO_NOT_RETRY"
                    if type(error) is NegativeStopCommitUnknown
                    else "COMMITTED_READBACK_REQUIRED",
                    "operation_id": str(error.operation_id),
                    "execution_authority": False,
                }
            ).decode("ascii")
        )
        return 3 if type(error) is NegativeStopCommitUnknown else 4
    except Exception:  # noqa: BLE001 -- never echo private arguments, paths or driver messages.
        print('{"status":"REFUSED","execution_authority":false}')
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
