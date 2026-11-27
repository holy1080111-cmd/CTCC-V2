"""Explicit stopped-owner DB0058→0059 upgrade with a single writer grant."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from datetime import UTC
from pathlib import Path

from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import native_role_identity_0056_v2 as identity
from app.core import native_role_preflight_0056_full_diagnostic_v1 as roles
from app.database.native_pg_tls_v1 import _read_bounded_regular_file_v1
from app.domain import native_close_intent_catalog_v55 as close_catalog
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_catalog_0058_v1 as protective_catalog
from app.domain import native_retrospective_oco_schema_v59 as terminal
from app.domain.source_primitives import canonical, sha
from scripts import current0055_runtime_grants as grants
from scripts import current0059_migration_pin as migration_source
from scripts import native_owner_catalog_snapshot_0058_v1 as catalog
from scripts import native_owner_retained_rows_v2 as retained_rows
from scripts import native_owner_route_preflight_0056_v1 as route
from scripts import native_owner_target_plan_0056_v1 as private_inputs
from scripts import native_owner_upgrade_0057_v1 as owner_tools
from scripts import native_owner_upgrade_0058_v1 as previous
from scripts.evidence_json import read_evidence_json

ROOT = Path(__file__).resolve().parents[1]
PARENT = migration_source.PARENT
HEAD = migration_source.HEAD
CONFIRMATION = "UPGRADE CTCC OWNER DB0058 TO DB0059"
PINS_SCHEMA = "ctcc.owner_profile0059.reviewed_inputs.v1"
_PREDICATE_TARGET = f"{terminal.FUNCTION}({terminal.FUNCTION_IDENTITY})"
_PRESERVED_ROW_FIELDS = (
    "row_encoding",
    "rows",
    "row_layouts",
    "sequence_state",
    "role_state_sha256",
)

_UNCHANGED_CATALOG = text(
    catalog.LOGICAL_CATALOG_ENTRIES_V1
    + """, normalized AS (
 SELECT kind,CASE WHEN kind='function' AND value->>'name'='qualification_reservation_update'
       AND value->>'arguments'='' THEN value-'definition' ELSE value END AS value
 FROM entries WHERE NOT coalesce(CASE kind
   WHEN 'function' THEN value->>'name'=:predicate AND value->>'arguments'='rid text, closing_at timestamp with time zone'
   WHEN 'index' THEN value->>'index'=:index_name
   WHEN 'relation' THEN value->>'relname'=:index_name
   WHEN 'attribute' THEN value->>'relation'=:index_name ELSE false END,false)
), document AS (
 SELECT jsonb_agg(jsonb_build_array(kind,value) ORDER BY kind,value::text)::text AS raw
 FROM normalized
)
SELECT pg_catalog.octet_length(raw),
 pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(raw,'UTF8')),'hex')
FROM document
"""
)
_NO_SUCCESSOR = text("""
SELECT pg_catalog.to_regclass(:index_name) IS NULL
 AND pg_catalog.to_regprocedure(:predicate) IS NULL
""")
_STOPPED_CONTROLS = text("""
SELECT environment,account_id,control_revision,owner_sha256,owner_epoch,state_json,state_sha256,
 emergency_stop,arm_request_id,arm_expires_at,lease_until,created_at,updated_at
FROM public.demo_account_controls ORDER BY environment,account_id LIMIT 4097
""")
_RECOVERY_INVENTORY = text("""
WITH held AS (
 SELECT coalesce(
   r.environment='demo' AND r.settlement_currency='USDT'
   AND r.state='uncertain' AND r.state_revision=3
   AND r.request_json::jsonb->>'contract_version'='ctcc-reservation-request-native-v4'
   AND encode(sha256(convert_to(r.request_json,'UTF8')),'hex')=r.request_sha256
   AND active.control_revision>0 AND active.emergency_stop
   AND active.arm_request_id IS NULL AND active.arm_expires_at IS NULL
   AND active.lease_until<=pg_catalog.clock_timestamp()
   AND consumed.from_state='reserved' AND consumed.to_state='consumed'
   AND consumed.reason_code='consumed_with_control_bound_intent_v1'
   AND prior.from_state='consumed' AND prior.to_state='uncertain'
   AND prior.reason_code='post_submit_native_uncertain_v1' AND prior.occurred_at=r.updated_at
   AND initial.observation_kind='initial' AND initial.status='uncertain'
   AND saved.outer_intent->>'version'='ctcc-control-bound-submit-intent-v1'
   AND saved.outer_intent->'execution_authority'='false'::jsonb
   AND saved.outer_intent->'order_retry_authority'='false'::jsonb
   AND saved.outer_intent->>'intent_sha256'=encode(sha256(convert_to(saved.outer_intent->>'intent_json','UTF8')),'hex')
   AND saved.purpose->>'operator_request_sha256' ~ '^[0-9a-f]{64}$'
   AND saved.purpose=jsonb_build_object(
     'schema','ctcc.demo.normal_protected_entry_intent_purpose.v1','action','entry_hold',
     'operator_request_sha256',saved.purpose->>'operator_request_sha256',
     'reservation_id',r.reservation_id,'reservation_request_sha256',r.request_sha256,
     'inner_intent_sha256',saved.outer_intent->>'intent_sha256',
     'execution_authority',false,'order_retry_authority',false)
   AND initial.intent_transition_id=consumed.id AND initial.intent_sha256=saved.intent_digest
   AND data.observation_kind='reconciliation' AND data.status='uncertain'
   AND data.intent_transition_id=consumed.id AND data.intent_sha256=saved.intent_digest
   AND encode(sha256(convert_to(data.capture_json,'UTF8')),'hex')=data.capture_sha256
   AND saved.terminal->>'version'='ctcc.native_retrospective_oco_terminal_journal_data.v1'
   AND saved.terminal->>'reservation_id'=r.reservation_id
   AND saved.terminal->>'request_sha256'=r.request_sha256
   AND saved.terminal->>'intent_sha256'=saved.intent_digest
   AND saved.terminal->'risk_hold_retained'='true'::jsonb
   AND saved.terminal->'release_authority'='false'::jsonb
   AND saved.terminal->'execution_authority'='false'::jsonb
   AND saved.terminal->'order_retry_authority'='false'::jsonb
   AND saved.terminal->>'assessment_sha256'=encode(sha256(convert_to(saved.terminal->>'assessment_json','UTF8')),'hex')
   AND assessed.proof->>'version'='ctcc.native_retrospective_original_oco_exit_data.v1'
   AND assessed.proof->>'classification'='retrospective_original_oco_full_exit_flat'
   AND assessed.proof->>'reservation_id'=r.reservation_id
   AND assessed.proof->>'reservation_request_sha256'=r.request_sha256
   AND assessed.proof->>'intent_sha256'=saved.intent_digest
   AND assessed.proof->>'operator_request_sha256'=saved.purpose->>'operator_request_sha256'
   AND evaluated.outcome_id=data.previous_sha256 AND evaluated.sequence=data.sequence-1
   AND evaluated.status='uncertain' AND evaluated.observation_kind='reconciliation'
   AND evaluated.intent_sha256=saved.intent_digest
   AND evaluated.capture_json::jsonb->>'version'='ctcc.native_read_manifest.v1'
   AND evaluated.capture_json::jsonb->>'reservation_id'=r.reservation_id
   AND evaluated.capture_json::jsonb->>'computation'='completed'
   AND evaluated.capture_json::jsonb->>'assessment_sha256'=saved.terminal->>'assessment_sha256'
   AND raw.outcome_id=evaluated.previous_sha256 AND raw.sequence=evaluated.sequence-1
   AND raw.status='uncertain' AND raw.observation_kind='reconciliation'
   AND raw.intent_sha256=saved.intent_digest
   AND raw.capture_json::jsonb->>'version'='ctcc.native_read_manifest.v1'
   AND raw.capture_json::jsonb->>'computation'='not_evaluated'
   AND raw.capture_json::jsonb->'assessment_sha256'='null'::jsonb
   AND evaluated.capture_json::jsonb-ARRAY['computation','assessment_sha256','raw_manifest_outcome_id']
       =raw.capture_json::jsonb-ARRAY['computation','assessment_sha256']
   AND NOT EXISTS (SELECT 1 FROM public.qualification_submission_outcomes prohibited
     WHERE prohibited.reservation_id=r.reservation_id
     AND prohibited.capture_json::jsonb->>'version' IN (
       'ctcc.native_protected_hold.v1','ctcc.native_controlled_close_intent.v1',
       'ctcc.native_zero_fok_flat_closure.v1','ctcc.native_owned_filled_flat_closure.v1',
       'ctcc.native_protective_flat_closure.v1','ctcc.native_retrospective_oco_flat_closure.v1')),
 false) AS retainable
 FROM public.qualification_reservations r
 LEFT JOIN public.demo_account_controls active
   ON active.environment=r.environment AND active.account_id=r.account_id
 LEFT JOIN public.qualification_reservation_transitions consumed
   ON consumed.reservation_id=r.reservation_id AND consumed.state_revision=2
 LEFT JOIN public.qualification_reservation_transitions prior
   ON prior.reservation_id=r.reservation_id AND prior.state_revision=3
 LEFT JOIN public.qualification_submission_outcomes initial
   ON initial.reservation_id=r.reservation_id AND initial.sequence=1
 LEFT JOIN LATERAL (SELECT q.* FROM public.qualification_submission_outcomes q
   WHERE q.reservation_id=r.reservation_id ORDER BY q.sequence DESC LIMIT 1) data ON true
 CROSS JOIN LATERAL (SELECT consumed.evidence_json::jsonb AS outer_intent,
   consumed.evidence_json::jsonb->'normal_protected_entry_purpose' AS purpose,
   encode(sha256(convert_to(consumed.evidence_json,'UTF8')),'hex') AS intent_digest,
   data.capture_json::jsonb AS terminal) saved
 CROSS JOIN LATERAL (SELECT (saved.terminal->>'assessment_json')::jsonb AS proof) assessed
 LEFT JOIN public.qualification_submission_outcomes evaluated
   ON evaluated.reservation_id=r.reservation_id AND evaluated.outcome_id=saved.terminal->>'manifest_outcome_id'
 LEFT JOIN public.qualification_submission_outcomes raw
   ON raw.reservation_id=r.reservation_id AND raw.outcome_id=evaluated.capture_json::jsonb->>'raw_manifest_outcome_id'
 WHERE r.state<>'reconciled_flat'
)
SELECT count(*) FILTER (WHERE NOT retainable),count(*) FILTER (WHERE retainable) FROM held
""")


class OwnerProfileUpgrade0059Refused(ValueError):
    pass


class OwnerProfileUpgrade0059CommitUnknown(RuntimeError):
    pass


class OwnerProfileUpgrade0059ReadbackRequired(RuntimeError):
    pass


def _need(value):
    if value is not True:
        raise OwnerProfileUpgrade0059Refused("owner_profile_0059_refused") from None


@dataclass(frozen=True, slots=True, repr=False)
class OwnerProfileUpgrade0059PinsV1:
    source_commit: str
    source_tree: str
    source_archive_sha256: str
    route: route.OwnerRoutePinsV1
    role_names: tuple[str, str, str]
    role_oids: tuple[int, int, int]
    installed_catalog_sha256: str | None = None


def _grant_delta(names):
    before = profiles.grant_plan(profiles.DB0058, names)
    after = profiles.grant_plan(profiles.DB0059, names)
    expected = grants._Grant("FUNCTION", _PREDICATE_TARGET, ("EXECUTE",), names[0])
    _need(len(before) == 44 and after == (*before, expected))
    return expected


def _pins(pins):
    _need(type(pins) is OwnerProfileUpgrade0059PinsV1)
    _need(type(pins.route) is route.OwnerRoutePinsV1)
    _need(pins.route.database_head in (PARENT, HEAD))
    _need(
        type(pins.role_names) is tuple
        and len(pins.role_names) == 3
        and all(type(name) is str for name in pins.role_names)
        and pins.route.owner not in pins.role_names
        and type(pins.role_oids) is tuple
        and len(pins.role_oids) == 3
        and all(
            type(oid) is int and 0 < oid < 2**32 and oid != pins.route.owner_oid
            for oid in pins.role_oids
        )
        and len(set(pins.role_oids)) == 3
        and (
            pins.installed_catalog_sha256 is None
            or pins.route.database_head == HEAD
            and owner_tools.old._pin(
                pins.installed_catalog_sha256, owner_tools.old._HEX
            )
        )
    )
    _grant_delta(pins.role_names)


def _prepare(pins, dsn, ca, archive):
    _pins(pins)
    private_inputs._require_private_file(dsn)
    # The default source graph remains 0058. Open the independently pinned
    # successor explicitly, and verify the physical database head via SQL.
    parent_route = replace(pins.route, database_head=PARENT)
    prepared = route._prepare(
        parent_route, owner_dsn_file=dsn, ca_file=ca, profile=profiles.DB0058
    )
    _need(prepared.source_head == PARENT)
    owner_tools.old._verify_reviewed_source_archive(
        archive,
        source_commit=pins.source_commit,
        source_tree=pins.source_tree,
        source_archive_sha256=pins.source_archive_sha256,
        source_manifest_sha256=pins.route.source_manifest_sha256,
    )
    return prepared, _script()


def _script():
    config = migration_source.successor_migration_config_v1(ROOT)
    return ScriptDirectory.from_config(config)


async def _checked_connection(connection, pins, head, *, read_only):
    await owner_tools.old._marker_safe_v2(connection, pins)
    owner_tools._checked_owner(
        tuple((await connection.execute(route._PROFILE_SQL)).one()),
        pins,
        head,
        read_only=read_only,
    )


async def _owner_identity(owner, pins):
    profile = profiles.from_head(pins.route.database_head)
    factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    async with factory() as session, session.begin():
        for sql in roles._OWNER_SETTINGS:
            await session.execute(text(sql))
        await retained_rows.heap_am.lock_native_owner_marker_v1(session)
        await _checked_connection(session, pins, profile.value, read_only=True)
        actor = await roles._identity_at_0056(
            session, pins.route.owner, profile=profile
        )
        _need(
            (actor[3], actor[4], actor[8])
            == (pins.route.owner_oid, pins.route.database_oid, pins.route.port)
        )
        return actor


async def _role_observation(selected, owner, pins):
    profile = profiles.from_head(pins.route.database_head)
    async with owner_tools.old._marker_checked_v2(owner, pins):
        before = await _owner_identity(owner, pins)
        actual = await identity.observe_restricted_role_identity_0056_v2(
            selected, source=ROOT, profile=profile
        )
        after = await _owner_identity(owner, pins)
    _need(
        type(actual) is identity.NativeRoleIdentity0056V2
        and actual.schema
        == profiles.schema(profile, "ctcc.native_only.restricted_role_identity0056.v2")
        and actual.deployment_reference_authenticated is False
        and before == after
        and actual.database_oid == pins.route.database_oid
        and actual.owner_oid == pins.route.owner_oid
        and actual.role_names == pins.role_names
        and actual.role_oids == pins.role_oids
        and actual.server_incarnation_sha256 == owner_tools._server_sha(before, profile)
        and actual.startup_admission is actual.execution_authority is False
        and actual.admission == "DENY"
    )
    return actual, before


async def _catalog_state(connection, pins, profile):
    role_oids = await grants._roles(connection, pins.role_names, pins.route.owner_oid)
    _need(tuple(role_oids[name] for name in pins.role_names) == pins.role_oids)
    plan = profiles.grant_plan(profile, pins.role_names)
    expected = grants._expected_acl(plan, role_oids, pins.route.owner_oid)
    targets = await grants._target_oids(
        connection, expected, pins.route.owner_oid, granted=True
    )
    await grants._access(connection, plan, role_oids, granted=True, targets=targets)
    _need(
        await connection.scalar(
            catalog.NEW_LIVE_ACCESS,
            {
                "tables": list(previous.ADDED_TABLES),
                "functions": list(previous._live_functions()),
            },
        )
        is True
    )
    if profile is profiles.DB0058:
        _need(
            await connection.scalar(
                _NO_SUCCESSOR,
                {
                    "index_name": f"public.{terminal.INDEX_NAME}",
                    "predicate": f"public.{_PREDICATE_TARGET}",
                },
            )
            is True
        )
    original = await connection.scalar(text(close_catalog.CATALOG_SQL))
    protective_catalog.observe_catalog(
        await connection.scalar(text(protective_catalog.catalog_sql(profile))),
        owner=pins.route.owner_oid,
        original_close=original,
        profile=profile,
        writer=pins.role_oids[0] if profile is profiles.DB0059 else None,
    )
    size, digest = (
        await connection.execute(
            _UNCHANGED_CATALOG,
            {"predicate": terminal.FUNCTION, "index_name": terminal.INDEX_NAME},
        )
    ).one()
    _need(type(size) is int and 0 < size <= 32 * 1024 * 1024)
    _need(owner_tools.old._pin(digest, owner_tools.old._HEX))
    return digest


async def _stopped_inventory(connection):
    now = (
        await connection.scalar(text("SELECT pg_catalog.clock_timestamp()"))
    ).astimezone(UTC)
    controls = [
        {
            **dict(row),
            **{
                name: row[name].astimezone(UTC).isoformat()
                for name in ("lease_until", "created_at", "updated_at")
            },
        }
        for row in (await connection.execute(_STOPPED_CONTROLS)).mappings().all()
    ]
    automation = await connection.scalar(
        text(
            "SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM public.demo_automation_state s"
        )
    )
    blocked, retained = (await connection.execute(_RECOVERY_INVENTORY)).one()
    _need(type(blocked) is type(retained) is int and blocked == 0 and retained >= 0)
    counts = {
        name: await connection.scalar(text(sql))
        for name, sql in owner_tools._COUNTS.items()
        if name != "reservations"
    }
    # Reservations are measured by the successor-specific blocked/retained
    # query above. The other stopped controls and counts are identical to 58.
    owner_tools._validate_local(
        {
            "now": now.isoformat(),
            "controls": controls,
            "automation": automation,
            "counts": {**counts, "reservations": blocked},
        }
    )
    return retained


async def _inventory(connection, pins, head, *, read_only):
    await retained_rows.heap_am.require_native_owner_storage_v1(connection)
    await _checked_connection(connection, pins, head, read_only=read_only)
    unchanged = await _catalog_state(connection, pins, profiles.from_head(head))
    relations = await owner_tools._relations(connection, lock=False)
    retained = await _stopped_inventory(connection)
    await previous._live_stopped(connection)
    return {
        "relations": relations,
        "snapshot": await owner_tools._snapshot(connection, relations, pins),
        "logical": await previous._logical(connection),
        "unchanged_catalog_sha256": unchanged,
        "retained_marked_demo_uncertain_count": retained,
    }


async def _readonly_inventory(owner, pins):
    async with owner_tools.old._marker_checked_v2(owner, pins) as connection:
        return await _inventory(
            connection, pins, pins.route.database_head, read_only=True
        )


def _preserved(before, after):
    _need(before["relations"] == after["relations"])
    _need(before["unchanged_catalog_sha256"] == after["unchanged_catalog_sha256"])
    _need(before["snapshot"]["row_encoding"] == retained_rows.ROW_ENCODING)
    _need(
        before["retained_marked_demo_uncertain_count"]
        == after["retained_marked_demo_uncertain_count"]
    )
    _need(
        all(
            before["snapshot"][name] == after["snapshot"][name]
            for name in _PRESERVED_ROW_FIELDS
        )
    )


def _migrate(connection, script):
    migration = MigrationContext.configure(
        connection, opts={"fn": lambda heads, _: script._upgrade_revs(HEAD, heads)}
    )
    _need(migration.get_current_heads() == (PARENT,))
    with Operations.context(migration), migration.begin_transaction():
        migration.run_migrations()
    _need(migration.get_current_heads() == (HEAD,))


async def _apply(connection, pins, script):
    await connection.run_sync(_migrate, script)
    await connection.exec_driver_sql(_grant_delta(pins.role_names).sql())
    return await _inventory(connection, pins, HEAD, read_only=False)


async def _commit_once(owner, pins, script, expected):
    attempted = committed = False
    stage = "OWNER_LOCK"
    try:
        async with asyncio.timeout(240), owner.connect() as connection:
            transaction = await connection.begin()
            try:
                for sql in owner_tools.old._OWNER_SETTINGS:
                    await connection.exec_driver_sql(sql)
                await owner_tools.old._marker_safe_v2(connection, pins)
                await connection.execute(owner_tools.old._OWNER_LOCK)
                await connection.exec_driver_sql(owner_tools.old._LOCK_REVISION)
                await retained_rows.heap_am.require_native_owner_storage_v1(connection)
                await owner_tools._relations(connection, lock=True)
                stage = "LOCKED_PREVIOUS_INVENTORY"
                before = await _inventory(connection, pins, PARENT, read_only=False)
                _need(before == expected)

                stage = "REHEARSAL"
                rehearsal = await connection.begin_nested()
                preview = await _apply(connection, pins, script)
                _preserved(before, preview)
                await rehearsal.rollback()
                stage = "ROLLBACK_READBACK"
                _need(
                    await _inventory(connection, pins, PARENT, read_only=False)
                    == before
                )

                stage = "FINAL_MIGRATION"
                final = await _apply(connection, pins, script)
                _preserved(before, final)
                _need(final["logical"] == preview["logical"])
                stage = "FINAL_SOURCE_READBACK"
                source = route._source_for_profile(profiles.DB0058)
                _need(
                    source.actual_source_head == PARENT
                    and source.manifest_sha256 == pins.route.source_manifest_sha256
                    and source.execution_authority is False
                    and _script().get_heads() == [HEAD]
                )
                attempted = True
                await transaction.commit()
                committed = True
                return final
            except BaseException:
                if not attempted:
                    await transaction.rollback()
                raise
    except BaseException:  # noqa: BLE001 -- exact stage only, no driver or credential text.
        if committed:
            raise OwnerProfileUpgrade0059ReadbackRequired(
                "owner_profile_0059_committed_readback_required"
            ) from None
        if attempted:
            raise OwnerProfileUpgrade0059CommitUnknown(
                "owner_profile_0059_commit_unknown_do_not_retry"
            ) from None
        failure = OwnerProfileUpgrade0059Refused("owner_profile_0059_refused")
        failure.stage = stage
        raise failure from None


def _installed_pin(state):
    return sha(
        canonical(
            {
                "schema": "ctcc.owner_profile0059.installed_catalog_pin.v1",
                "migration_sha256": migration_source.MIGRATION_SHA256,
                "reservation_guard_sha256": terminal.CURRENT_BODY_SHA256,
                "predicate_sha256": terminal.PREDICATE_BODY_SHA256,
                "catalog": state["logical"],
            }
        )
    )


def _receipt(pins, prepared, before_identity, after_identity, before, after, *, status):
    wrote = status == "PASS"
    return {
        "schema": "ctcc.owner_profile0059.commit_readback.v1",
        "status": status,
        "database_head_before": pins.route.database_head,
        "database_head_after": HEAD,
        "source_head": HEAD,
        "source_commit": pins.source_commit,
        "source_tree": pins.source_tree,
        "source_archive_sha256": pins.source_archive_sha256,
        "source_manifest_sha256": prepared.manifest_sha256,
        "parent_migration_inventory_sha256": prepared.migration_sha256,
        "migration_sha256": migration_source.MIGRATION_SHA256,
        "before_role_profile_sha256": before_identity.stable_identity_sha256,
        "after_role_profile_sha256": after_identity.stable_identity_sha256,
        "rows_sha256": sha(
            canonical(
                {name: before["snapshot"][name] for name in _PRESERVED_ROW_FIELDS}
            )
        ),
        "installed_catalog_sha256": _installed_pin(after),
        "reservation_guard_sha256": terminal.CURRENT_BODY_SHA256,
        "predicate_sha256": terminal.PREDICATE_BODY_SHA256,
        "restricted_grant_statements_after": 45,
        "grants_executed": int(wrote),
        "live_grants_executed": 0,
        "ddl_rehearsal_executed": wrote,
        "commit_provenance_verified": wrote,
        "stopped_local_inventory_verified": True,
        "retained_marked_demo_uncertain_count": before[
            "retained_marked_demo_uncertain_count"
        ],
        "exchange_flat_verified": False,
        "account_complete": False,
        "startup_admission": False,
        "execution_authority": False,
        "order_writes": False,
    }


async def install_reviewed_owner_profile_0059_v1(
    pins, *, owner_dsn_file, ca_file, source_archive_file, confirmation=None
):
    """Default to read-only preflight; explicitly opt into one atomic upgrade."""
    committed = False
    try:
        _pins(pins)
        _need(
            confirmation is None
            or type(confirmation) is str
            and confirmation == CONFIRMATION
            and pins.route.database_head == PARENT
        )
        inputs = owner_dsn_file, ca_file, source_archive_file
        prepared, script = _prepare(pins, *inputs)
        async with AsyncExitStack() as stack:
            owner, selected = await owner_tools._configured_resources(
                stack, prepared, pins
            )
            before = await _readonly_inventory(owner, pins)
            original_identity, incarnation = await _role_observation(
                selected, owner, pins
            )
            _need(await _readonly_inventory(owner, pins) == before)
            fresh, _ = _prepare(pins, *inputs)
            owner_tools._same_source(prepared, fresh)

            if pins.route.database_head == HEAD:
                if pins.installed_catalog_sha256 is not None:
                    _need(_installed_pin(before) == pins.installed_catalog_sha256)
                    status = "ALREADY_INSTALLED_READBACK_PASS"
                else:
                    status = "INSTALLED_OBSERVED_READBACK_PASS"
                return _receipt(
                    pins,
                    prepared,
                    original_identity,
                    original_identity,
                    before,
                    before,
                    status=status,
                )
            if confirmation is None:
                return {
                    "schema": "ctcc.owner_profile0059.dry_run.v1",
                    "status": "DRY_RUN_PASS",
                    "database_head": PARENT,
                    "source_head": HEAD,
                    "role_profile_sha256": original_identity.stable_identity_sha256,
                    "migration_sha256": migration_source.MIGRATION_SHA256,
                    "ddl_rehearsal_executed": False,
                    "grants_executed": 0,
                    "retained_marked_demo_uncertain_count": before[
                        "retained_marked_demo_uncertain_count"
                    ],
                    "exchange_flat_verified": False,
                    "startup_admission": False,
                    "execution_authority": False,
                    "order_writes": False,
                }
            final = await _commit_once(owner, pins, script, before)
            committed = True
            after_pins = replace(
                pins,
                route=replace(pins.route, database_head=HEAD),
                installed_catalog_sha256=_installed_pin(final),
            )
            observed = await _readonly_inventory(owner, after_pins)
            after_identity, after_incarnation = await _role_observation(
                selected, owner, after_pins
            )
            _need(observed == final and incarnation == after_incarnation)
            _need(await _readonly_inventory(owner, after_pins) == observed)
            last, _ = _prepare(after_pins, *inputs)
            owner_tools._same_source(prepared, last)
            return _receipt(
                pins,
                prepared,
                original_identity,
                after_identity,
                before,
                observed,
                status="PASS",
            )
    except (
        OwnerProfileUpgrade0059CommitUnknown,
        OwnerProfileUpgrade0059ReadbackRequired,
    ):
        raise
    except BaseException:  # noqa: BLE001 -- redact all private connection and snapshot details.
        if committed:
            raise OwnerProfileUpgrade0059ReadbackRequired(
                "owner_profile_0059_committed_readback_required"
            ) from None
        raise OwnerProfileUpgrade0059Refused("owner_profile_0059_refused") from None


def _load_pins(path, expected_sha):
    _need(owner_tools.old._pin(expected_sha, owner_tools.old._HEX))
    private_inputs._require_private_file(path)
    raw = _read_bounded_regular_file_v1(path, 65536)
    _need(sha(raw) == expected_sha)
    value = read_evidence_json(raw)
    _need(
        type(value) is dict
        and canonical(value) == raw
        and value.keys()
        == {"schema", *OwnerProfileUpgrade0059PinsV1.__dataclass_fields__}
        and value["schema"] == PINS_SCHEMA
        and type(value["route"]) is dict
        and value["route"].keys() == route.OwnerRoutePinsV1.__dataclass_fields__.keys()
        and type(value["role_names"]) is list
        and type(value["role_oids"]) is list
    )
    pins = OwnerProfileUpgrade0059PinsV1(
        source_commit=value["source_commit"],
        source_tree=value["source_tree"],
        source_archive_sha256=value["source_archive_sha256"],
        route=route.OwnerRoutePinsV1(**value["route"]),
        role_names=tuple(value["role_names"]),
        role_oids=tuple(value["role_oids"]),
        installed_catalog_sha256=value["installed_catalog_sha256"],
    )
    _pins(pins)
    return pins


def main(argv=None):
    class PrivateParser(argparse.ArgumentParser):
        def error(self, message):
            _need(False)

    parser = PrivateParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--reviewed-pins-file", type=Path, required=True)
    parser.add_argument("--reviewed-pins-sha256", required=True)
    parser.add_argument("--owner-dsn-file", type=Path, required=True)
    parser.add_argument("--ca-file", type=Path, required=True)
    parser.add_argument("--source-archive-file", type=Path, required=True)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--confirmation")
    try:
        args = parser.parse_args(argv)
        _need(
            args.execute
            and args.confirmation == CONFIRMATION
            or not args.execute
            and args.confirmation is None
        )
        result = asyncio.run(
            install_reviewed_owner_profile_0059_v1(
                _load_pins(args.reviewed_pins_file, args.reviewed_pins_sha256),
                owner_dsn_file=args.owner_dsn_file,
                ca_file=args.ca_file,
                source_archive_file=args.source_archive_file,
                confirmation=args.confirmation,
            )
        )
    except OwnerProfileUpgrade0059CommitUnknown:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0059_commit_unknown_do_not_retry"}'
        )
        return 3
    except OwnerProfileUpgrade0059ReadbackRequired:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0059_committed_readback_required"}'
        )
        return 4
    except BaseException:  # noqa: BLE001 -- fixed CLI code for refusals or cancellation.
        print('{"status":"REFUSED","code":"owner_profile_0059_refused"}')
        return 1
    print(canonical(result).decode("ascii"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
