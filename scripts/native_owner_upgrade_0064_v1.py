"""Owner-only installation and readback of the stopped DB0064 report profile."""

from __future__ import annotations

import argparse
import asyncio
from contextlib import AsyncExitStack
from dataclasses import dataclass, replace
from pathlib import Path

from alembic.script import ScriptDirectory
from sqlalchemy import text

from app.database.native_pg_tls_v1 import _read_bounded_regular_file_v1
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_retained_report_schema_v64 as retained_report
from app.domain.source_primitives import canonical, sha
from scripts import current0064_migration_pin as migration
from scripts import native_owner_catalog_snapshot_0058_v1 as catalog
from scripts import native_owner_upgrade_0063_v1 as previous
from scripts.current0055_runtime_grants import _Grant

ROOT = Path(__file__).resolve().parents[1]
HEAD, PARENT = migration.HEAD, migration.PARENT
CONFIRMATION = "UPGRADE CTCC OWNER STOPPED DB0063 TO DB0064 REPORT ONLY"
PINS_SCHEMA = "ctcc.owner_profile0064.reviewed_inputs.v1"
_COMMIT_UNKNOWN = "owner_profile_0064_commit_unknown_do_not_retry"
_READBACK_REQUIRED = "owner_profile_0064_committed_readback_required"

_INHERITED_CATALOG = text(
    catalog.LOGICAL_CATALOG_ENTRIES_V1
    + """, document AS (
 SELECT jsonb_agg(jsonb_build_array(kind,value) ORDER BY kind,value::text)::text AS raw
 FROM entries
 WHERE kind<>'function'
   OR (value->>'name' IS DISTINCT FROM :report AND value->>'name' IS DISTINCT FROM :legacy)
)
SELECT pg_catalog.octet_length(raw),
 pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(raw,'UTF8')),'hex')
FROM document
"""
)
_CATALOG_PARAMETERS = {
    "report": retained_report.REPORT_FUNCTION,
    "legacy": retained_report.LEGACY_FUNCTION,
}
_REPORT_CATALOG = text(retained_report.CATALOG_SQL)


class OwnerProfileUpgrade0064Refused(ValueError):
    def __init__(self, stage: str = "INPUTS") -> None:
        super().__init__("owner_profile_0064_refused")
        self.stage = stage


class OwnerProfileUpgrade0064CommitUnknown(RuntimeError):
    """Reconcile the outcome independently before considering another commit."""


class OwnerProfileUpgrade0064ReadbackRequired(RuntimeError):
    """Commit returned. Complete an independent readback."""


@dataclass(frozen=True, slots=True, repr=False)
class OwnerProfileUpgrade0064PinsV1:
    source_commit: str
    source_tree: str
    source_archive_sha256: str
    route: previous.route.OwnerRoutePinsV1
    role_names: tuple[str, str, str]
    role_oids: tuple[int, int, int]
    installed_catalog_sha256: str | None = None


def _need(condition) -> None:
    if condition is not True:
        raise OwnerProfileUpgrade0064Refused() from None


def _pins(pins) -> None:
    old = previous.owner_tools.old
    _need(
        type(pins) is OwnerProfileUpgrade0064PinsV1
        and type(pins.route) is previous.route.OwnerRoutePinsV1
        and pins.route.database_head in (PARENT, HEAD)
        and type(pins.role_names) is tuple
        and len(pins.role_names) == 3
        and all(type(name) is str for name in pins.role_names)
        and len(set(pins.role_names)) == 3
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
            and old._pin(pins.installed_catalog_sha256, old._HEX)
        )
    )
    inherited = profiles.grant_plan(profiles.DB0063, pins.role_names)
    adds = tuple(
        _Grant(
            "FUNCTION",
            signature.removeprefix("public."),
            ("EXECUTE",),
            pins.role_names[0],
        )
        for signature in (
            retained_report.REPORT_SIGNATURE,
            retained_report.LEGACY_SIGNATURE,
        )
    )
    _need(
        len(inherited) == 47
        and profiles.grant_plan(profiles.DB0064, pins.role_names) == inherited + adds
    )


def _graph():
    return ScriptDirectory.from_config(migration.successor_migration_config_v1(ROOT))


def _prepare(pins, dsn, ca, archive):
    _pins(pins)
    previous.private_inputs._require_private_file(dsn)
    # Prepare only the transport against the base source graph. Physical head
    # checks always use the exact expected 0063 or 0064 in the next transaction.
    prepared = previous.route._prepare(
        replace(pins.route, database_head="0058"),
        owner_dsn_file=dsn,
        ca_file=ca,
        profile=profiles.DB0058,
    )
    _need(prepared.source_head == "0058")
    previous.owner_tools.old._verify_reviewed_source_archive(
        archive,
        source_commit=pins.source_commit,
        source_tree=pins.source_tree,
        source_archive_sha256=pins.source_archive_sha256,
        source_manifest_sha256=pins.route.source_manifest_sha256,
    )
    graph = _graph()
    graph.get_revision(HEAD).module._require_schema_source()
    return prepared, graph


async def _installed_inventory(connection, pins, graph, *, read_only):
    await previous.retained.heap_am.require_native_owner_storage_v1(connection)
    await previous.flat_tools._checked_connection(
        connection, pins, HEAD, read_only=read_only
    )
    acl = await previous.report_tools._catalog_state(connection, pins, profiles.DB0064)
    owner, writer = pins.route.owner_oid, pins.role_oids[0]
    guard = await connection.scalar(text(previous.configuration.CATALOG_SQL))
    previous.cold_catalog.observe_catalog(
        guard, owner=owner, actor=writer, owner_mode=False
    )
    legacy = await connection.scalar(text(previous.legacy.CATALOG_SQL))
    legacy_digest = previous.legacy.observe_catalog(legacy, owner=owner, writer=writer)
    count, digest, uncertain = await previous.cold_tools._stopped_and_retained(
        connection, pins, graph.get_revision("0061").module
    )
    _need(count == 0 and uncertain == 0)
    await connection.run_sync(graph.get_revision("0062").module._prove_local_stop)
    relations = await previous.owner_tools._relations(connection, lock=False)
    return {
        "head": HEAD,
        "relations": relations,
        "snapshot": await previous.owner_tools._snapshot(connection, relations, pins),
        "logical": await previous.live_tools._logical(connection),
        "acl_catalog_sha256": acl,
        "cold_catalog_sha256": sha(canonical(guard)),
        "legacy_catalog_sha256": legacy_digest,
        "retained_prepared_count": count,
        "retained_prepared_sha256": digest,
        "retained_uncertain_count": uncertain,
    }


async def _inventory(connection, pins, head, graph, *, read_only):
    if head == PARENT:
        state = await previous._inventory(
            connection, pins, PARENT, graph, read_only=read_only
        )
    else:
        _need(head == HEAD)
        state = await _installed_inventory(connection, pins, graph, read_only=read_only)
    owner, writer = pins.route.owner_oid, pins.role_oids[0]
    predecessor = graph.get_revision(PARENT).module
    _need(
        await connection.scalar(
            predecessor._OWNED_TABLES,
            {"owner": owner, "writer": writer, "tables": list(previous.legacy.TABLES)},
        )
        is True
    )
    actual = await connection.scalar(_REPORT_CATALOG)
    if head == PARENT:
        _need(actual == [])
        functions = ()
    else:
        functions = retained_report.observe_catalog(actual, owner=owner, writer=writer)
    size, digest = (
        await connection.execute(_INHERITED_CATALOG, _CATALOG_PARAMETERS)
    ).one()
    old = previous.owner_tools.old
    _need(
        type(size) is int
        and 0 < size <= 32 * 1024 * 1024
        and old._pin(digest, old._HEX)
    )
    return state | {
        "inherited_catalog_sha256": digest,
        "retained_report_functions": functions,
    }


async def _observe(owner, pins, graph):
    async with previous.owner_tools.old._marker_checked_v2(owner, pins) as connection:
        return await _inventory(
            connection, pins, pins.route.database_head, graph, read_only=True
        )


async def _migrate(connection, pins, graph, before):
    await connection.run_sync(previous.cold_tools._migrate_to, graph, PARENT, HEAD)
    after = await _inventory(connection, pins, HEAD, graph, read_only=False)
    previous._preserved(before, after)
    _need(
        after["inherited_catalog_sha256"] == before["inherited_catalog_sha256"]
        and after["legacy_catalog_sha256"] == before["legacy_catalog_sha256"]
    )
    return after


async def _commit_once(owner, pins, graph, expected):
    attempted = committed = False
    stage = "OWNER_LOCK"
    tools = previous.owner_tools
    try:
        async with asyncio.timeout(300), owner.connect() as connection:
            transaction = await connection.begin()
            try:
                for sql in tools.old._OWNER_SETTINGS:
                    await connection.exec_driver_sql(sql)
                await tools.old._marker_safe_v2(connection, pins)
                await connection.execute(tools.old._OWNER_LOCK)
                await connection.exec_driver_sql(tools.old._LOCK_REVISION)
                await previous.retained.heap_am.require_native_owner_storage_v1(
                    connection
                )
                await tools._relations(connection, lock=True)
                stage = "LOCKED_PREDECESSOR"
                before = await _inventory(
                    connection, pins, PARENT, graph, read_only=False
                )
                _need(before == expected)
                stage = "REHEARSAL"
                rehearsal = await connection.begin_nested()
                preview = await _migrate(connection, pins, graph, before)
                await rehearsal.rollback()
                stage = "ROLLBACK_READBACK"
                _need(
                    await _inventory(connection, pins, PARENT, graph, read_only=False)
                    == before
                )
                stage = "FINAL_MIGRATION"
                final = await _migrate(connection, pins, graph, before)
                _need(final["logical"] == preview["logical"])
                stage = "FINAL_SOURCE"
                source = previous.route._source_for_profile(profiles.DB0058)
                _need(
                    source.actual_source_head == "0058"
                    and source.manifest_sha256 == pins.route.source_manifest_sha256
                    and source.execution_authority is False
                    and _graph().get_heads() == [HEAD]
                )
                attempted = True
                await transaction.commit()
                committed = True
                return final
            except BaseException:
                if not attempted:
                    await transaction.rollback()
                raise
    except BaseException:  # noqa: BLE001 -- fixed stages and commit states only.
        if committed:
            raise OwnerProfileUpgrade0064ReadbackRequired(_READBACK_REQUIRED) from None
        if attempted:
            raise OwnerProfileUpgrade0064CommitUnknown(_COMMIT_UNKNOWN) from None
        raise OwnerProfileUpgrade0064Refused(stage) from None


def _installed_pin(state):
    return sha(
        canonical(
            {
                "schema": "ctcc.owner_profile0064.installed_catalog_pin.v1",
                "migration_sha256": migration.MIGRATION_SHA256,
                "catalog": state["logical"],
                "cold_catalog_sha256": state["cold_catalog_sha256"],
                "legacy_catalog_sha256": state["legacy_catalog_sha256"],
                "retained_report_functions": state["retained_report_functions"],
            }
        )
    )


def _receipt(pins, first, second, before, after, *, status):
    wrote = status == "PASS"
    return {
        "schema": "ctcc.owner_profile0064.result.v1",
        "status": status,
        "database_head_before": before["head"],
        "database_head_after": after["head"],
        "source_head": HEAD,
        "default_source_head": "0058",
        "source_commit": pins.source_commit,
        "source_tree": pins.source_tree,
        "source_archive_sha256": pins.source_archive_sha256,
        "source_manifest_sha256": pins.route.source_manifest_sha256,
        "migration0064_sha256": migration.MIGRATION_SHA256,
        "role_before_sha256": first.stable_identity_sha256,
        "role_after_sha256": second.stable_identity_sha256,
        "preserved_rows_sha256": sha(canonical(previous._row_data(before))),
        "inherited_catalog_sha256": after["inherited_catalog_sha256"],
        "installed_catalog_sha256": _installed_pin(after)
        if after["head"] == HEAD
        else None,
        "restricted_grant_statements_after": 49 if after["head"] == HEAD else 47,
        "commit_provenance_verified": wrote,
        "stopped_local_inventory_verified": True,
        "exchange_flat_verified": False,
        "account_complete": False,
        "startup_admission": False,
        "execution_authority": False,
        "venue_requests": 0,
        "order_writes": 0,
        "notion_writes": 0,
    }


async def install_reviewed_owner_profile_0064_v1(
    pins, *, owner_dsn_file, ca_file, source_archive_file, confirmation=None
):
    """Dry-run by default, with one explicit stopped report-only upgrade."""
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
        prepared, graph = _prepare(pins, *inputs)
        async with AsyncExitStack() as stack:
            tools = previous.owner_tools
            stage = "TLS_ROLES"
            owner, selected = await tools._configured_resources(stack, prepared, pins)
            stage = "STOPPED_CATALOG"
            before = await _observe(owner, pins, graph)
            first, incarnation = await previous.flat_tools._role_observation(
                selected, owner, pins
            )
            stage = "INDEPENDENT_READBACK"
            _need(await _observe(owner, pins, graph) == before)
            stage = "SOURCE_READBACK"
            fresh, _ = _prepare(pins, *inputs)
            tools._same_source(prepared, fresh)
            if pins.route.database_head == HEAD:
                status = "INSTALLED_OBSERVED_READBACK_PASS"
                if pins.installed_catalog_sha256 is not None:
                    _need(_installed_pin(before) == pins.installed_catalog_sha256)
                    status = "ALREADY_INSTALLED_READBACK_PASS"
                return _receipt(pins, first, first, before, before, status=status)
            if confirmation is None:
                return _receipt(
                    pins, first, first, before, before, status="DRY_RUN_PASS"
                )
            final = await _commit_once(owner, pins, graph, before)
            committed = True
            after_pins = replace(
                pins,
                route=replace(pins.route, database_head=HEAD),
                installed_catalog_sha256=_installed_pin(final),
            )
            observed = await _observe(owner, after_pins, graph)
            second, last_incarnation = await previous.flat_tools._role_observation(
                selected, owner, after_pins
            )
            _need(observed == final and incarnation == last_incarnation)
            _need(await _observe(owner, after_pins, graph) == final)
            last, _ = _prepare(after_pins, *inputs)
            tools._same_source(prepared, last)
            return _receipt(pins, first, second, before, observed, status="PASS")
    except (
        OwnerProfileUpgrade0064CommitUnknown,
        OwnerProfileUpgrade0064ReadbackRequired,
    ):
        raise
    except BaseException:  # noqa: BLE001 -- fixed stages and commit states only.
        if committed:
            raise OwnerProfileUpgrade0064ReadbackRequired(_READBACK_REQUIRED) from None
        raise OwnerProfileUpgrade0064Refused(stage) from None


def _load_pins(path, digest):
    old = previous.owner_tools.old
    _need(old._pin(digest, old._HEX))
    previous.private_inputs._require_private_file(path)
    raw = _read_bounded_regular_file_v1(path, 65536)
    _need(sha(raw) == digest)
    value = previous.read_evidence_json(raw)
    fields = OwnerProfileUpgrade0064PinsV1.__dataclass_fields__
    _need(
        type(value) is dict
        and canonical(value) == raw
        and value.keys() == {"schema", *fields}
        and value["schema"] == PINS_SCHEMA
        and type(value["route"]) is dict
        and value["route"].keys()
        == previous.route.OwnerRoutePinsV1.__dataclass_fields__.keys()
        and type(value["role_names"]) is list
        and type(value["role_oids"]) is list
    )
    parsed = {key: value[key] for key in fields}
    parsed.update(
        route=previous.route.OwnerRoutePinsV1(**value["route"]),
        role_names=tuple(value["role_names"]),
        role_oids=tuple(value["role_oids"]),
    )
    return OwnerProfileUpgrade0064PinsV1(**parsed)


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
            install_reviewed_owner_profile_0064_v1(
                _load_pins(args.reviewed_pins_file, args.reviewed_pins_sha256),
                owner_dsn_file=args.owner_dsn_file,
                ca_file=args.ca_file,
                source_archive_file=args.source_archive_file,
                confirmation=args.confirmation,
            )
        )
    except OwnerProfileUpgrade0064CommitUnknown:
        print(
            canonical({"status": "INCOMPLETE", "code": _COMMIT_UNKNOWN}).decode("ascii")
        )
        return 3
    except OwnerProfileUpgrade0064ReadbackRequired:
        print(
            canonical({"status": "INCOMPLETE", "code": _READBACK_REQUIRED}).decode(
                "ascii"
            )
        )
        return 4
    except OwnerProfileUpgrade0064Refused as error:
        print(
            canonical(
                {"status": "REFUSED", "code": str(error), "stage": error.stage}
            ).decode("ascii")
        )
        return 1
    except BaseException:  # noqa: BLE001 -- fixed CLI refusal only.
        print('{"status":"REFUSED","code":"owner_profile_0064_refused"}')
        return 1
    print(canonical(result).decode("ascii"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
