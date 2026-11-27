"""Install the stopped DB0060 reporting schema and its single writer grant."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from pathlib import Path

from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text

from app.database.native_pg_tls_v1 import _read_bounded_regular_file_v1
from app.domain import native_close_intent_catalog_v55 as close_catalog
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_catalog_0058_v1 as protective_catalog
from app.domain import native_protective_report_catalog_v58 as report_catalog
from app.domain import native_retrospective_report_schema_v60 as reporting
from app.domain.source_primitives import canonical, sha
from scripts import current0055_runtime_grants as grants
from scripts import current0060_migration_pin as migration_source
from scripts import native_owner_catalog_snapshot_0058_v1 as catalog
from scripts import native_owner_retained_rows_v2 as retained
from scripts import native_owner_route_preflight_0056_v1 as route
from scripts import native_owner_target_plan_0056_v1 as private_inputs
from scripts import native_owner_upgrade_0057_v1 as owner_tools
from scripts import native_owner_upgrade_0058_v1 as live_tools
from scripts import native_owner_upgrade_0059_v1 as previous
from scripts.evidence_json import read_evidence_json

ROOT = Path(__file__).resolve().parents[1]
PARENT, HEAD = migration_source.PARENT, migration_source.HEAD
CONFIRMATION = "UPGRADE CTCC OWNER DB0059 TO DB0060 REPORT ONLY"
PINS_SCHEMA = "ctcc.owner_profile0060.reviewed_inputs.v1"
_SIGNATURE = f"{reporting.FUNCTION}({reporting.FUNCTION_IDENTITY})"
_DISPATCH_ARGS = "oid text, rid text, report_sha text, policy_sha text"
_UNCHANGED_CATALOG = text(
    catalog.LOGICAL_CATALOG_ENTRIES_V1
    + """, retained AS (
 SELECT kind, CASE WHEN kind='function'
   AND value->>'name'='qualification_native_report_eligible_v55'
   AND value->>'arguments'=:args THEN value-'definition' ELSE value END AS value
 FROM entries WHERE NOT coalesce(kind='function'
   AND value->>'name'=:reporting AND value->>'arguments'=:args,false)
), document AS (
 SELECT jsonb_agg(jsonb_build_array(kind,value) ORDER BY kind,value::text)::text AS raw
 FROM retained
)
SELECT pg_catalog.octet_length(raw),
 pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(raw,'UTF8')),'hex')
FROM document
"""
)


class OwnerProfileUpgrade0060Refused(ValueError):
    """The reviewed stopped-owner operation could not be verified."""

    def __init__(self, stage: str = "INPUTS") -> None:
        super().__init__("owner_profile_0060_refused")
        self.stage = stage


class OwnerProfileUpgrade0060CommitUnknown(RuntimeError):
    """Commit was attempted. Only independent readback is appropriate."""


class OwnerProfileUpgrade0060ReadbackRequired(RuntimeError):
    """Commit returned, but independent acceptance remains unconfirmed."""


@dataclass(frozen=True, slots=True, repr=False)
class OwnerProfileUpgrade0060PinsV1:
    source_commit: str
    source_tree: str
    source_archive_sha256: str
    route: route.OwnerRoutePinsV1
    role_names: tuple[str, str, str]
    role_oids: tuple[int, int, int]
    installed_catalog_sha256: str | None = None


def _need(condition):
    if condition is not True:
        raise OwnerProfileUpgrade0060Refused() from None


def _grant_delta(names):
    before = profiles.grant_plan(profiles.DB0059, names)
    after = profiles.grant_plan(profiles.DB0060, names)
    wanted = grants._Grant("FUNCTION", _SIGNATURE, ("EXECUTE",), names[0])
    _need(len(before) == 45 and after == (*before, wanted))
    return wanted


def _pins(pins):
    _need(
        type(pins) is OwnerProfileUpgrade0060PinsV1
        and type(pins.route) is route.OwnerRoutePinsV1
        and pins.route.database_head in (PARENT, HEAD)
        and type(pins.role_names) is tuple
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


def _script():
    return ScriptDirectory.from_config(
        migration_source.successor_migration_config_v1(ROOT)
    )


def _prepare(pins, dsn, ca, archive):
    _pins(pins)
    private_inputs._require_private_file(dsn)
    # The default release graph is 0058. This route verifier is source-only.
    # _checked_connection independently reads the physical 0059/0060 head.
    prepared = route._prepare(
        replace(pins.route, database_head="0058"),
        owner_dsn_file=dsn,
        ca_file=ca,
        profile=profiles.DB0058,
    )
    _need(prepared.source_head == "0058")
    owner_tools.old._verify_reviewed_source_archive(
        archive,
        source_commit=pins.source_commit,
        source_tree=pins.source_tree,
        source_archive_sha256=pins.source_archive_sha256,
        source_manifest_sha256=pins.route.source_manifest_sha256,
    )
    return prepared, _script()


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
                "tables": list(live_tools.ADDED_TABLES),
                "functions": list(live_tools._live_functions()),
            },
        )
        is True
    )
    if profile is profiles.DB0059:
        _need(
            await connection.scalar(
                text("SELECT pg_catalog.to_regprocedure(:signature) IS NULL"),
                {"signature": f"public.{_SIGNATURE}"},
            )
            is True
        )
    owner, writer = pins.route.owner_oid, pins.role_oids[0]
    original = await connection.scalar(text(close_catalog.CATALOG_SQL))
    protective_catalog.observe_catalog(
        await connection.scalar(text(protective_catalog.catalog_sql(profile))),
        owner=owner,
        original_close=original,
        profile=profile,
        writer=writer,
    )
    report_catalog.observe_catalog(
        await connection.scalar(text(report_catalog.catalog_sql(profile))),
        owner=owner,
        actor=writer,
        owner_mode=False,
        profile=profile,
        writer=writer,
    )
    size, digest = (
        await connection.execute(
            _UNCHANGED_CATALOG,
            {"args": _DISPATCH_ARGS, "reporting": reporting.FUNCTION},
        )
    ).one()
    _need(type(size) is int and 0 < size <= 32 * 1024 * 1024)
    _need(owner_tools.old._pin(digest, owner_tools.old._HEX))
    return digest


async def _inventory(connection, pins, head, script, *, read_only):
    await retained.heap_am.require_native_owner_storage_v1(connection)
    await previous._checked_connection(connection, pins, head, read_only=read_only)
    _need(await previous._stopped_inventory(connection) == 0)
    migration = script.get_revision(HEAD).module
    _need(await connection.scalar(migration._STOPPED_INVENTORY) is True)
    unchanged = await _catalog_state(connection, pins, profiles.from_head(head))
    relations = await owner_tools._relations(connection, lock=False)
    return {
        "relations": relations,
        "snapshot": await owner_tools._snapshot(connection, relations, pins),
        "logical": await live_tools._logical(connection),
        "unchanged_catalog_sha256": unchanged,
    }


async def _observe(owner, pins, script):
    async with owner_tools.old._marker_checked_v2(owner, pins) as connection:
        return await _inventory(
            connection, pins, pins.route.database_head, script, read_only=True
        )


def _row_data(state):
    return {name: state["snapshot"][name] for name in previous._PRESERVED_ROW_FIELDS}


def _preserved(before, after):
    _need(
        before["relations"] == after["relations"]
        and before["unchanged_catalog_sha256"] == after["unchanged_catalog_sha256"]
        and before["snapshot"]["row_encoding"] == retained.ROW_ENCODING
        and _row_data(before) == _row_data(after)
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
    return await _inventory(connection, pins, HEAD, script, read_only=False)


async def _commit_once(owner, pins, script, expected):
    attempted = committed = False
    step = "OWNER_LOCK"
    try:
        async with asyncio.timeout(240), owner.connect() as connection:
            transaction = await connection.begin()
            try:
                for sql in owner_tools.old._OWNER_SETTINGS:
                    await connection.exec_driver_sql(sql)
                await owner_tools.old._marker_safe_v2(connection, pins)
                await connection.execute(owner_tools.old._OWNER_LOCK)
                await connection.exec_driver_sql(owner_tools.old._LOCK_REVISION)
                await retained.heap_am.require_native_owner_storage_v1(connection)
                await owner_tools._relations(connection, lock=True)
                step = "LOCKED_PREDECESSOR"
                before = await _inventory(
                    connection, pins, PARENT, script, read_only=False
                )
                _need(before == expected)
                step = "REHEARSAL"
                rehearsal = await connection.begin_nested()
                preview = await _apply(connection, pins, script)
                _preserved(before, preview)
                await rehearsal.rollback()
                step = "ROLLBACK_READBACK"
                _need(
                    await _inventory(connection, pins, PARENT, script, read_only=False)
                    == before
                )
                step = "FINAL_MIGRATION"
                final = await _apply(connection, pins, script)
                _preserved(before, final)
                # The same new function may have a different catalog OID.
                # Each observation independently verified exact definition and ACL.
                _need(final["logical"] == preview["logical"])
                step = "FINAL_SOURCE"
                source = route._source_for_profile(profiles.DB0058)
                _need(
                    source.actual_source_head == "0058"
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
    except BaseException:  # noqa: BLE001 -- expose only fixed maintenance outcomes.
        if committed:
            raise OwnerProfileUpgrade0060ReadbackRequired(
                "owner_profile_0060_committed_readback_required"
            ) from None
        if attempted:
            raise OwnerProfileUpgrade0060CommitUnknown(
                "owner_profile_0060_commit_unknown_do_not_retry"
            ) from None
        raise OwnerProfileUpgrade0060Refused(step) from None


def _installed_pin(state):
    return sha(
        canonical(
            {
                "schema": "ctcc.owner_profile0060.installed_catalog_pin.v1",
                "migration_sha256": migration_source.MIGRATION_SHA256,
                "report_predicate_sha256": reporting.PREDICATE_BODY_SHA256,
                "report_dispatcher_sha256": reporting.ELIGIBLE_BODY_SHA256,
                "report_policy_sha256": reporting.REPORT_POLICY_SHA256,
                "catalog": state["logical"],
            }
        )
    )


def _receipt(pins, role_before, role_after, before, after, *, status):
    wrote = status == "PASS"
    dry_run = status == "DRY_RUN_PASS"
    return {
        "schema": "ctcc.owner_profile0060.result.v1",
        "status": status,
        "database_head_before": pins.route.database_head,
        "database_head_after": PARENT if dry_run else HEAD,
        "source_head": HEAD,
        "default_source_head": "0058",
        "source_commit": pins.source_commit,
        "source_tree": pins.source_tree,
        "source_archive_sha256": pins.source_archive_sha256,
        "source_manifest_sha256": pins.route.source_manifest_sha256,
        "migration_sha256": migration_source.MIGRATION_SHA256,
        "report_predicate_sha256": reporting.PREDICATE_BODY_SHA256,
        "report_dispatcher_sha256": reporting.ELIGIBLE_BODY_SHA256,
        "report_policy_sha256": reporting.REPORT_POLICY_SHA256,
        "role_before_sha256": role_before.stable_identity_sha256,
        "role_after_sha256": role_after.stable_identity_sha256,
        "preserved_rows_sha256": sha(canonical(_row_data(before))),
        "installed_catalog_sha256": None if dry_run else _installed_pin(after),
        "restricted_grant_statements_after": 45 if dry_run else 46,
        "grants_executed": int(wrote),
        "ddl_rehearsal_executed": wrote,
        "commit_provenance_verified": wrote,
        "stopped_local_inventory_verified": True,
        "report_only": True,
        "exchange_flat_verified": False,
        "account_complete": False,
        "startup_admission": False,
        "execution_authority": False,
        "venue_requests": 0,
        "order_writes": 0,
        "notion_writes": 0,
    }


async def install_reviewed_owner_profile_0060_v1(
    pins, *, owner_dsn_file, ca_file, source_archive_file, confirmation=None
):
    """Observe by default. Execute only the exact stopped 0059→0060 operation."""
    committed = False
    stage = "INPUTS"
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
            stage = "TLS_ROLES"
            owner, selected = await owner_tools._configured_resources(
                stack, prepared, pins
            )
            stage = "STOPPED_CATALOG"
            before = await _observe(owner, pins, script)
            stage = "ROLE_READBACK"
            first, incarnation = await previous._role_observation(selected, owner, pins)
            stage = "INDEPENDENT_READBACK"
            _need(await _observe(owner, pins, script) == before)
            stage = "SOURCE_READBACK"
            fresh, _ = _prepare(pins, *inputs)
            owner_tools._same_source(prepared, fresh)
            if pins.route.database_head == HEAD:
                if pins.installed_catalog_sha256 is None:
                    status = "INSTALLED_OBSERVED_READBACK_PASS"
                else:
                    _need(_installed_pin(before) == pins.installed_catalog_sha256)
                    status = "ALREADY_INSTALLED_READBACK_PASS"
                return _receipt(pins, first, first, before, before, status=status)
            if confirmation is None:
                return _receipt(
                    pins, first, first, before, before, status="DRY_RUN_PASS"
                )
            stage = "UPDATE"
            final = await _commit_once(owner, pins, script, before)
            committed = True
            after_pins = replace(
                pins,
                route=replace(pins.route, database_head=HEAD),
                installed_catalog_sha256=_installed_pin(final),
            )
            observed = await _observe(owner, after_pins, script)
            second, final_incarnation = await previous._role_observation(
                selected, owner, after_pins
            )
            _need(observed == final and incarnation == final_incarnation)
            _need(await _observe(owner, after_pins, script) == final)
            last, _ = _prepare(after_pins, *inputs)
            owner_tools._same_source(prepared, last)
            return _receipt(pins, first, second, before, observed, status="PASS")
    except (
        OwnerProfileUpgrade0060CommitUnknown,
        OwnerProfileUpgrade0060ReadbackRequired,
    ):
        raise
    except BaseException as exc:
        # Keep DSNs and SQL out of the result.
        if committed:
            raise OwnerProfileUpgrade0060ReadbackRequired(
                "owner_profile_0060_committed_readback_required"
            ) from None
        if stage == "UPDATE" and type(exc) is OwnerProfileUpgrade0060Refused:
            raise
        raise OwnerProfileUpgrade0060Refused(stage) from None


def _load_pins(path, digest):
    _need(owner_tools.old._pin(digest, owner_tools.old._HEX))
    private_inputs._require_private_file(path)
    raw = _read_bounded_regular_file_v1(path, 65536)
    _need(sha(raw) == digest)
    value = read_evidence_json(raw)
    _need(
        type(value) is dict
        and canonical(value) == raw
        and value.keys()
        == {"schema", *OwnerProfileUpgrade0060PinsV1.__dataclass_fields__}
        and value["schema"] == PINS_SCHEMA
        and type(value["route"]) is dict
        and value["route"].keys() == route.OwnerRoutePinsV1.__dataclass_fields__.keys()
        and type(value["role_names"]) is list
        and type(value["role_oids"]) is list
    )
    fields = {
        key: value[key] for key in OwnerProfileUpgrade0060PinsV1.__dataclass_fields__
    }
    fields.update(
        route=route.OwnerRoutePinsV1(**value["route"]),
        role_names=tuple(value["role_names"]),
        role_oids=tuple(value["role_oids"]),
    )
    pins = OwnerProfileUpgrade0060PinsV1(**fields)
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
            install_reviewed_owner_profile_0060_v1(
                _load_pins(args.reviewed_pins_file, args.reviewed_pins_sha256),
                owner_dsn_file=args.owner_dsn_file,
                ca_file=args.ca_file,
                source_archive_file=args.source_archive_file,
                confirmation=args.confirmation,
            )
        )
    except OwnerProfileUpgrade0060CommitUnknown:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0060_commit_unknown_do_not_retry"}'
        )
        return 3
    except OwnerProfileUpgrade0060ReadbackRequired:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0060_committed_readback_required"}'
        )
        return 4
    except OwnerProfileUpgrade0060Refused as exc:
        print(
            canonical(
                {"status": "REFUSED", "code": str(exc), "stage": exc.stage}
            ).decode("ascii")
        )
        return 1
    except BaseException:  # noqa: BLE001 -- fixed CLI outcome.
        print('{"status":"REFUSED","code":"owner_profile_0060_refused"}')
        return 1
    print(canonical(result).decode("ascii"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
