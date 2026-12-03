"""Explicit, stopped owner upgrade from physical DB0061 to DB0063.

This is an owner-only maintenance command. It keeps the original stopped
controls, retained reports, and restricted roles under one locked transaction.
The default migration graph and every older owner command remain unchanged.
"""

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
from app.domain import native_leverage_configuration_catalog_v55 as configuration
from app.domain import native_leverage_configuration_cold_catalog_v61 as cold_catalog
from app.domain import native_stopped_legacy_exposure_0063_v1 as legacy
from app.domain.source_primitives import canonical, sha
from scripts import current0061_migration_pin as migration61
from scripts import current0062_migration_pin as migration62
from scripts import current0063_migration_pin as migration63
from scripts import native_owner_retained_rows_v2 as retained
from scripts import native_owner_route_preflight_0056_v1 as route
from scripts import native_owner_target_plan_0056_v1 as private_inputs
from scripts import native_owner_upgrade_0057_v1 as owner_tools
from scripts import native_owner_upgrade_0058_v1 as live_tools
from scripts import native_owner_upgrade_0059_v1 as flat_tools
from scripts import native_owner_upgrade_0060_v1 as report_tools
from scripts import native_owner_upgrade_0061_v1 as cold_tools
from scripts.current0055_runtime_grants import _Grant
from scripts.evidence_json import read_evidence_json

ROOT = Path(__file__).resolve().parents[1]
HEAD, PARENT = migration63.HEAD, migration61.HEAD
SUPPORTED = (PARENT, HEAD)
CONFIRMATION = "UPGRADE CTCC OWNER STOPPED DB0061 TO DB0063"
PINS_SCHEMA = "ctcc.owner_profile0063.reviewed_inputs.v1"
_PRESERVED = flat_tools._PRESERVED_ROW_FIELDS


class OwnerProfileUpgrade0063Refused(ValueError):
    """Fixed, credential-free refusal stage."""

    def __init__(self, stage: str = "INPUTS") -> None:
        super().__init__("owner_profile_0063_refused")
        self.stage = stage


class OwnerProfileUpgrade0063CommitUnknown(RuntimeError):
    """Commit was attempted; never repeat it without independent readback."""


class OwnerProfileUpgrade0063ReadbackRequired(RuntimeError):
    """Commit returned but independent owner/role proof did not finish."""


@dataclass(frozen=True, slots=True, repr=False)
class OwnerProfileUpgrade0063PinsV1:
    source_commit: str
    source_tree: str
    source_archive_sha256: str
    route: route.OwnerRoutePinsV1
    role_names: tuple[str, str, str]
    role_oids: tuple[int, int, int]
    installed_catalog_sha256: str | None = None


def _need(condition) -> None:
    if condition is not True:
        raise OwnerProfileUpgrade0063Refused() from None


def _pins(pins) -> None:
    _need(
        type(pins) is OwnerProfileUpgrade0063PinsV1
        and type(pins.route) is route.OwnerRoutePinsV1
        and pins.route.database_head in SUPPORTED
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
    names = pins.role_names
    _need(
        len(profiles.grant_plan(profiles.DB0061, names)) == 46
        and profiles.grant_plan(profiles.DB0062, names)
        == profiles.grant_plan(profiles.DB0061, names)
        and len(profiles.grant_plan(profiles.DB0063, names)) == 47
        and profiles.grant_plan(profiles.DB0063, names)[:-1]
        == profiles.grant_plan(profiles.DB0061, names)
        and profiles.grant_plan(profiles.DB0063, names)[-1]
        == _Grant("FUNCTION", f"{legacy.FUNCTION}()", ("EXECUTE",), names[0])
    )


def _script():
    return ScriptDirectory.from_config(migration63.successor_migration_config_v1(ROOT))


def _prepare(pins, dsn, ca, archive):
    _pins(pins)
    private_inputs._require_private_file(dsn)
    # The legacy source admission is the physical reviewed 0058 source scope;
    # every observed DB head below is the actual 0061/62/63 head.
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


async def _inventory(connection, pins, head, graph, *, read_only):
    """Read actual physical stopped state, grants, catalog and every row."""
    _need(head in ("0061", "0062", "0063"))
    await retained.heap_am.require_native_owner_storage_v1(connection)
    await flat_tools._checked_connection(connection, pins, head, read_only=read_only)
    profile = profiles.from_head(head)
    acl_catalog = await report_tools._catalog_state(connection, pins, profile)
    guard = await connection.scalar(text(configuration.CATALOG_SQL))
    cold_catalog.observe_catalog(
        guard,
        owner=pins.route.owner_oid,
        actor=pins.role_oids[0],
        owner_mode=False,
    )
    guard_digest = sha(canonical(guard))
    installed61 = graph.get_revision("0061").module
    count, prepared_digest, uncertain = await cold_tools._stopped_and_retained(
        connection, pins, installed61
    )
    # DB0062 requires a genuinely empty stopped inventory. The older DB0061
    # owner operation permitted eligible prepared SET rows; this one does not.
    _need(count == 0 and uncertain == 0)
    if head == "0061":
        proof = await connection.run_sync(
            lambda sync_connection: installed61.prove_configuration_install_v1(
                sync_connection, database_head="0061", cold_installed=True
            )
        )
        _need(
            proof.owner_oid == pins.route.owner_oid
            and proof.writer_oid == pins.role_oids[0]
            and (proof.retained_prepared_count, proof.retained_prepared_sha256)
            == (count, prepared_digest)
        )
    else:
        installed62 = graph.get_revision("0062").module
        await connection.run_sync(installed62._prove_local_stop)
    actual_legacy = await connection.scalar(text(legacy.CATALOG_SQL))
    legacy_digest = (
        legacy.observe_catalog(
            actual_legacy, owner=pins.route.owner_oid, writer=pins.role_oids[0]
        )
        if head == "0063"
        else None
    )
    if head != "0063":
        _need(actual_legacy == [])
    relations = await owner_tools._relations(connection, lock=False)
    return {
        "head": head,
        "relations": relations,
        "snapshot": await owner_tools._snapshot(connection, relations, pins),
        "logical": await live_tools._logical(connection),
        "acl_catalog_sha256": acl_catalog,
        "cold_catalog_sha256": guard_digest,
        "legacy_catalog_sha256": legacy_digest,
        "retained_prepared_count": count,
        "retained_prepared_sha256": prepared_digest,
        "retained_uncertain_count": uncertain,
    }


async def _observe(owner, pins, graph):
    async with owner_tools.old._marker_checked_v2(owner, pins) as connection:
        return await _inventory(
            connection, pins, pins.route.database_head, graph, read_only=True
        )


def _row_data(state):
    return {name: state["snapshot"][name] for name in _PRESERVED}


def _preserved(before, after):
    _need(
        before["relations"] == after["relations"]
        and before["snapshot"]["row_encoding"] == retained.ROW_ENCODING
        and _row_data(before) == _row_data(after)
        and before["cold_catalog_sha256"] == after["cold_catalog_sha256"]
        and before["retained_prepared_count"] == after["retained_prepared_count"]
        and before["retained_prepared_sha256"] == after["retained_prepared_sha256"]
        and before["retained_uncertain_count"] == after["retained_uncertain_count"]
    )


async def _apply(connection, pins, graph):
    state = await _inventory(connection, pins, PARENT, graph, read_only=False)
    before = state
    for target in ("0062", "0063"):
        await connection.run_sync(cold_tools._migrate_to, graph, state["head"], target)
        state = await _inventory(connection, pins, target, graph, read_only=False)
        _preserved(before, state)
        _need(
            state["legacy_catalog_sha256"] is None
            if target == "0062"
            else type(state["legacy_catalog_sha256"]) is str
        )
    _need(state["head"] == HEAD and type(state["legacy_catalog_sha256"]) is str)
    return state


async def _commit_once(owner, pins, graph, expected):
    attempted = committed = False
    stage = "OWNER_LOCK"
    try:
        async with asyncio.timeout(300), owner.connect() as connection:
            transaction = await connection.begin()
            try:
                for sql in owner_tools.old._OWNER_SETTINGS:
                    await connection.exec_driver_sql(sql)
                await owner_tools.old._marker_safe_v2(connection, pins)
                await connection.execute(owner_tools.old._OWNER_LOCK)
                await connection.exec_driver_sql(owner_tools.old._LOCK_REVISION)
                await retained.heap_am.require_native_owner_storage_v1(connection)
                await owner_tools._relations(connection, lock=True)
                stage = "LOCKED_PREDECESSOR"
                before = await _inventory(
                    connection, pins, PARENT, graph, read_only=False
                )
                _need(before == expected)
                stage = "REHEARSAL"
                rehearsal = await connection.begin_nested()
                preview = await _apply(connection, pins, graph)
                _preserved(before, preview)
                await rehearsal.rollback()
                stage = "ROLLBACK_READBACK"
                _need(
                    await _inventory(connection, pins, PARENT, graph, read_only=False)
                    == before
                )
                stage = "FINAL_MIGRATION"
                final = await _apply(connection, pins, graph)
                _preserved(before, final)
                _need(final["logical"] == preview["logical"])
                stage = "FINAL_SOURCE"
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
    except BaseException:  # noqa: BLE001 -- never expose SQL, path or credential text.
        if committed:
            raise OwnerProfileUpgrade0063ReadbackRequired(
                "owner_profile_0063_committed_readback_required"
            ) from None
        if attempted:
            raise OwnerProfileUpgrade0063CommitUnknown(
                "owner_profile_0063_commit_unknown_do_not_retry"
            ) from None
        raise OwnerProfileUpgrade0063Refused(stage) from None


def _installed_pin(state):
    return sha(
        canonical(
            {
                "schema": "ctcc.owner_profile0063.installed_catalog_pin.v1",
                "migration0062_sha256": migration62.MIGRATION_SHA256,
                "migration0063_sha256": migration63.MIGRATION_SHA256,
                "catalog": state["logical"],
                "cold_catalog_sha256": state["cold_catalog_sha256"],
                "legacy_catalog_sha256": state["legacy_catalog_sha256"],
            }
        )
    )


def _receipt(pins, first, second, before, after, *, status):
    wrote = status == "PASS"
    return {
        "schema": "ctcc.owner_profile0063.result.v1",
        "status": status,
        "database_head_before": pins.route.database_head,
        "database_head_after": HEAD if wrote else pins.route.database_head,
        "source_head": HEAD,
        "default_source_head": "0058",
        "source_commit": pins.source_commit,
        "source_tree": pins.source_tree,
        "source_archive_sha256": pins.source_archive_sha256,
        "source_manifest_sha256": pins.route.source_manifest_sha256,
        "migration0062_sha256": migration62.MIGRATION_SHA256,
        "migration0063_sha256": migration63.MIGRATION_SHA256,
        "role_before_sha256": first.stable_identity_sha256,
        "role_after_sha256": second.stable_identity_sha256,
        "preserved_rows_sha256": sha(canonical(_row_data(before))),
        "retained_prepared_count": before["retained_prepared_count"],
        "retained_prepared_sha256": before["retained_prepared_sha256"],
        "retained_uncertain_count": before["retained_uncertain_count"],
        "installed_catalog_sha256": _installed_pin(after) if wrote else None,
        "restricted_grant_statements_after": len(
            profiles.grant_plan(
                profiles.DB0063
                if wrote
                else profiles.from_head(pins.route.database_head),
                pins.role_names,
            )
        ),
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


async def install_reviewed_owner_profile_0063_v1(
    pins, *, owner_dsn_file, ca_file, source_archive_file, confirmation=None
):
    """Observe by default; upgrade only after exact stopped confirmation."""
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
            stage = "TLS_ROLES"
            owner, selected = await owner_tools._configured_resources(
                stack, prepared, pins
            )
            stage = "STOPPED_CATALOG"
            before = await _observe(owner, pins, graph)
            stage = "ROLE_READBACK"
            first, incarnation = await flat_tools._role_observation(
                selected, owner, pins
            )
            stage = "INDEPENDENT_READBACK"
            _need(await _observe(owner, pins, graph) == before)
            stage = "SOURCE_READBACK"
            fresh, _ = _prepare(pins, *inputs)
            owner_tools._same_source(prepared, fresh)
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
            stage = "UPDATE"
            final = await _commit_once(owner, pins, graph, before)
            committed = True
            after_pins = replace(
                pins,
                route=replace(pins.route, database_head=HEAD),
                installed_catalog_sha256=_installed_pin(final),
            )
            observed = await _observe(owner, after_pins, graph)
            second, last_incarnation = await flat_tools._role_observation(
                selected, owner, after_pins
            )
            _need(observed == final and incarnation == last_incarnation)
            _need(await _observe(owner, after_pins, graph) == final)
            last, _ = _prepare(after_pins, *inputs)
            owner_tools._same_source(prepared, last)
            return _receipt(pins, first, second, before, observed, status="PASS")
    except (
        OwnerProfileUpgrade0063CommitUnknown,
        OwnerProfileUpgrade0063ReadbackRequired,
    ):
        raise
    except BaseException:  # noqa: BLE001 -- fixed stage, no private exception text.
        if committed:
            raise OwnerProfileUpgrade0063ReadbackRequired(
                "owner_profile_0063_committed_readback_required"
            ) from None
        raise OwnerProfileUpgrade0063Refused(stage) from None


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
        == {"schema", *OwnerProfileUpgrade0063PinsV1.__dataclass_fields__}
        and value["schema"] == PINS_SCHEMA
        and type(value["route"]) is dict
        and value["route"].keys() == route.OwnerRoutePinsV1.__dataclass_fields__.keys()
        and type(value["role_names"]) is list
        and type(value["role_oids"]) is list
    )
    fields = {
        key: value[key] for key in OwnerProfileUpgrade0063PinsV1.__dataclass_fields__
    }
    fields.update(
        route=route.OwnerRoutePinsV1(**value["route"]),
        role_names=tuple(value["role_names"]),
        role_oids=tuple(value["role_oids"]),
    )
    pins = OwnerProfileUpgrade0063PinsV1(**fields)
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
            install_reviewed_owner_profile_0063_v1(
                _load_pins(args.reviewed_pins_file, args.reviewed_pins_sha256),
                owner_dsn_file=args.owner_dsn_file,
                ca_file=args.ca_file,
                source_archive_file=args.source_archive_file,
                confirmation=args.confirmation,
            )
        )
    except OwnerProfileUpgrade0063CommitUnknown:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0063_commit_unknown_do_not_retry"}'
        )
        return 3
    except OwnerProfileUpgrade0063ReadbackRequired:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0063_committed_readback_required"}'
        )
        return 4
    except OwnerProfileUpgrade0063Refused as exc:
        print(
            canonical(
                {"status": "REFUSED", "code": str(exc), "stage": exc.stage}
            ).decode("ascii")
        )
        return 1
    except BaseException:  # noqa: BLE001 -- fixed CLI outcome only.
        print('{"status":"REFUSED","code":"owner_profile_0063_refused"}')
        return 1
    print(canonical(result).decode("ascii"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
