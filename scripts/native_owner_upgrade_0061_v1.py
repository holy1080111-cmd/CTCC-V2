"""Explicit stopped owner upgrade from DB0058/59/60 to DB0061.

The default graph and the older owner commands remain unchanged. This command
only accepts a separately reviewed owner route, source archive, and TLS CA.
It never creates an exchange or application execution authority.
"""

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

from app.database.native_pg_tls_v1 import _read_bounded_regular_file_v1
from app.domain import native_database_profile_v1 as profiles
from app.domain import (
    native_leverage_configuration_catalog_v55 as configuration_catalog,
)
from app.domain import native_leverage_configuration_cold_catalog_v61 as cold_catalog
from app.domain import native_leverage_configuration_cold_schema_v61 as cold
from app.domain.source_primitives import canonical, sha
from scripts import current0061_migration_pin as migration_source
from scripts import native_owner_retained_rows_v2 as retained
from scripts import native_owner_route_preflight_0056_v1 as route
from scripts import native_owner_target_plan_0056_v1 as private_inputs
from scripts import native_owner_upgrade_0057_v1 as owner_tools
from scripts import native_owner_upgrade_0058_v1 as live_tools
from scripts import native_owner_upgrade_0059_v1 as flat_tools
from scripts import native_owner_upgrade_0060_v1 as report_tools
from scripts.evidence_json import read_evidence_json

ROOT = Path(__file__).resolve().parents[1]
HEAD = migration_source.HEAD
SUPPORTED = ("0058", "0059", "0060", HEAD)
CONFIRMATION = "UPGRADE CTCC OWNER STOPPED DB0058/59/60 TO DB0061"
PINS_SCHEMA = "ctcc.owner_profile0061.reviewed_inputs.v1"
_PRESERVED = flat_tools._PRESERVED_ROW_FIELDS


class OwnerProfileUpgrade0061Refused(ValueError):
    """Only a fixed, credential-free stage is exposed to the caller."""

    def __init__(self, stage: str = "INPUTS") -> None:
        super().__init__("owner_profile_0061_refused")
        self.stage = stage


class OwnerProfileUpgrade0061CommitUnknown(RuntimeError):
    """A commit was attempted; an owner must independently reconcile it."""


class OwnerProfileUpgrade0061ReadbackRequired(RuntimeError):
    """A commit returned but independent acceptance did not finish."""


@dataclass(frozen=True, slots=True, repr=False)
class OwnerProfileUpgrade0061PinsV1:
    source_commit: str
    source_tree: str
    source_archive_sha256: str
    route: route.OwnerRoutePinsV1
    role_names: tuple[str, str, str]
    role_oids: tuple[int, int, int]
    installed_catalog_sha256: str | None = None


def _need(condition) -> None:
    if condition is not True:
        raise OwnerProfileUpgrade0061Refused() from None


def _pins(pins) -> None:
    _need(
        type(pins) is OwnerProfileUpgrade0061PinsV1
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
        len(profiles.grant_plan(profiles.DB0058, names)) == 44
        and len(profiles.grant_plan(profiles.DB0059, names)) == 45
        and len(profiles.grant_plan(profiles.DB0060, names)) == 46
        and profiles.grant_plan(profiles.DB0061, names)
        == profiles.grant_plan(profiles.DB0060, names)
    )
    flat_tools._grant_delta(names)
    report_tools._grant_delta(names)


def _script():
    return ScriptDirectory.from_config(
        migration_source.successor_migration_config_v1(ROOT)
    )


def _prepare(pins, dsn, ca, archive):
    _pins(pins)
    private_inputs._require_private_file(dsn)
    # Source graph is the reviewed 0058 release. Physical head checks below
    # always use the actual requested 0058/59/60/61 head, never this alias.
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


async def _stopped_and_retained(connection, pins, migration):
    """Keep every old stopped check; allow only independently proved SET rows."""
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
        for row in (await connection.execute(flat_tools._STOPPED_CONTROLS))
        .mappings()
        .all()
    ]
    automation = await connection.scalar(
        text(
            "SELECT jsonb_agg(to_jsonb(s) ORDER BY id) FROM public.demo_automation_state s"
        )
    )
    blocked, uncertain = (
        await connection.execute(flat_tools._RECOVERY_INVENTORY)
    ).one()
    _need(
        type(blocked) is int
        and blocked == 0
        and type(uncertain) is int
        and uncertain >= 0
    )
    counts = {
        name: await connection.scalar(text(sql))
        for name, sql in owner_tools._COUNTS.items()
        if name != "reservations"
    }
    document = {
        "now": now.isoformat(),
        "controls": controls,
        "automation": automation,
        "counts": {**counts, "reservations": blocked},
    }
    owner_tools._validate_stopped_local_state(document)
    _need(
        set(document["counts"]) == set(owner_tools._COUNTS)
        and all(
            type(value) is int and value >= 0 for value in document["counts"].values()
        )
        and all(
            value == 0
            for name, value in document["counts"].items()
            if name != "configuration"
        )
    )
    count, invalid, digest = (
        await connection.execute(
            migration._PREPARED,
            {"writer": pins.role_oids[0], "max_revisions": cold.MAX_CONTROL_REVISIONS},
        )
    ).one()
    _need(
        type(count) is int
        and count >= 0
        and type(invalid) is int
        and invalid == 0
        and type(digest) is str
        and owner_tools.old._pin(digest, owner_tools.old._HEX)
        and counts["configuration"] == count
    )
    await live_tools._live_stopped(connection)
    _need(await connection.scalar(migration._PREVIOUS._STOPPED_INVENTORY) is True)
    return count, digest, uncertain


async def _catalog_state(connection, pins, head, migration):
    profile = profiles.from_head(head)
    if head in ("0058", "0059"):
        catalog_digest = await flat_tools._catalog_state(connection, pins, profile)
    else:
        catalog_digest = await report_tools._catalog_state(connection, pins, profile)
    value = await connection.scalar(text(configuration_catalog.CATALOG_SQL))
    observer = cold_catalog if head == HEAD else configuration_catalog
    observer.observe_catalog(
        value, owner=pins.route.owner_oid, actor=pins.role_oids[0], owner_mode=False
    )
    if head in ("0060", HEAD):
        proof = await connection.run_sync(
            lambda sync_connection: migration.prove_configuration_install_v1(
                sync_connection,
                database_head=head,
                cold_installed=head == HEAD,
            )
        )
        _need(
            proof.owner_oid == pins.route.owner_oid
            and proof.writer_oid == pins.role_oids[0]
        )
        return catalog_digest, proof
    return catalog_digest, None


async def _inventory(connection, pins, head, script, *, read_only):
    """Read actual physical head, role grants, complete stop and retained rows."""
    await retained.heap_am.require_native_owner_storage_v1(connection)
    await flat_tools._checked_connection(connection, pins, head, read_only=read_only)
    migration = script.get_revision(HEAD).module
    catalog_digest, proof = await _catalog_state(connection, pins, head, migration)
    held = await _stopped_and_retained(connection, pins, migration)
    _need(
        proof is None
        or (proof.retained_prepared_count, proof.retained_prepared_sha256) == held[:2]
    )
    relations = await owner_tools._relations(connection, lock=False)
    return {
        "head": head,
        "relations": relations,
        "snapshot": await owner_tools._snapshot(connection, relations, pins),
        "logical": await live_tools._logical(connection),
        "catalog_digest": catalog_digest,
        "unchanged_configuration_catalog_sha256": (
            None if proof is None else proof.unchanged_catalog_sha256
        ),
        "retained_prepared_count": held[0],
        "retained_prepared_sha256": held[1],
        "retained_uncertain_count": held[2],
    }


async def _observe(owner, pins, script):
    async with owner_tools.old._marker_checked_v2(owner, pins) as connection:
        return await _inventory(
            connection, pins, pins.route.database_head, script, read_only=True
        )


def _row_data(state):
    return {name: state["snapshot"][name] for name in _PRESERVED}


def _preserved(before, after):
    _need(
        before["relations"] == after["relations"]
        and before["snapshot"]["row_encoding"] == retained.ROW_ENCODING
        and _row_data(before) == _row_data(after)
        and before["retained_prepared_count"] == after["retained_prepared_count"]
        and before["retained_prepared_sha256"] == after["retained_prepared_sha256"]
        and before["retained_uncertain_count"] == after["retained_uncertain_count"]
    )


def _migrate_to(connection, script, expected, target):
    migration = MigrationContext.configure(
        connection, opts={"fn": lambda heads, _: script._upgrade_revs(target, heads)}
    )
    _need(migration.get_current_heads() == (expected,))
    with Operations.context(migration), migration.begin_transaction():
        migration.run_migrations()
    _need(migration.get_current_heads() == (target,))


async def _apply(connection, pins, script, *, current_head):
    """Advance the real Alembic graph one original edge at a time."""
    _need(current_head in SUPPORTED[:-1])
    state = await _inventory(connection, pins, current_head, script, read_only=False)
    before = state
    for target in SUPPORTED[SUPPORTED.index(current_head) + 1 :]:
        prior = state
        await connection.run_sync(_migrate_to, script, state["head"], target)
        if target == "0059":
            await connection.exec_driver_sql(
                flat_tools._grant_delta(pins.role_names).sql()
            )
        elif target == "0060":
            await connection.exec_driver_sql(
                report_tools._grant_delta(pins.role_names).sql()
            )
        state = await _inventory(connection, pins, target, script, read_only=False)
        _preserved(before, state)
        if target == HEAD:
            _need(
                prior["head"] == "0060"
                and prior["unchanged_configuration_catalog_sha256"]
                == state["unchanged_configuration_catalog_sha256"]
            )
    _need(state["head"] == HEAD)
    return state


async def _commit_once(owner, pins, script, expected):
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
                    connection, pins, pins.route.database_head, script, read_only=False
                )
                _need(before == expected)
                stage = "REHEARSAL"
                rehearsal = await connection.begin_nested()
                preview = await _apply(
                    connection, pins, script, current_head=pins.route.database_head
                )
                _preserved(before, preview)
                await rehearsal.rollback()
                stage = "ROLLBACK_READBACK"
                _need(
                    await _inventory(
                        connection,
                        pins,
                        pins.route.database_head,
                        script,
                        read_only=False,
                    )
                    == before
                )
                stage = "FINAL_MIGRATION"
                final = await _apply(
                    connection, pins, script, current_head=pins.route.database_head
                )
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
    except BaseException:  # noqa: BLE001 -- never expose driver or credential text.
        if committed:
            raise OwnerProfileUpgrade0061ReadbackRequired(
                "owner_profile_0061_committed_readback_required"
            ) from None
        if attempted:
            raise OwnerProfileUpgrade0061CommitUnknown(
                "owner_profile_0061_commit_unknown_do_not_retry"
            ) from None
        raise OwnerProfileUpgrade0061Refused(stage) from None


def _installed_pin(state):
    return sha(
        canonical(
            {
                "schema": "ctcc.owner_profile0061.installed_catalog_pin.v1",
                "migration_sha256": migration_source.MIGRATION_SHA256,
                "catalog": state["logical"],
                "configuration_unchanged_sha256": state[
                    "unchanged_configuration_catalog_sha256"
                ],
            }
        )
    )


def _receipt(pins, first, second, before, after, *, status):
    wrote = status == "PASS"
    return {
        "schema": "ctcc.owner_profile0061.result.v1",
        "status": status,
        "database_head_before": pins.route.database_head,
        "database_head_after": HEAD if wrote else pins.route.database_head,
        "source_head": HEAD,
        "default_source_head": "0058",
        "source_commit": pins.source_commit,
        "source_tree": pins.source_tree,
        "source_archive_sha256": pins.source_archive_sha256,
        "source_manifest_sha256": pins.route.source_manifest_sha256,
        "migration_sha256": migration_source.MIGRATION_SHA256,
        "role_before_sha256": first.stable_identity_sha256,
        "role_after_sha256": second.stable_identity_sha256,
        "preserved_rows_sha256": sha(canonical(_row_data(before))),
        "retained_prepared_count": before["retained_prepared_count"],
        "retained_prepared_sha256": before["retained_prepared_sha256"],
        "installed_catalog_sha256": _installed_pin(after) if wrote else None,
        "restricted_grant_statements_after": len(
            profiles.grant_plan(
                profiles.DB0061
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


async def install_reviewed_owner_profile_0061_v1(
    pins, *, owner_dsn_file, ca_file, source_archive_file, confirmation=None
):
    """Observe by default; migrate only with exact reviewed stopped inputs."""
    committed = False
    stage = "INPUTS"
    try:
        _pins(pins)
        _need(
            confirmation is None
            or type(confirmation) is str
            and confirmation == CONFIRMATION
            and pins.route.database_head != HEAD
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
            first, incarnation = await flat_tools._role_observation(
                selected, owner, pins
            )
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
            second, last_incarnation = await flat_tools._role_observation(
                selected, owner, after_pins
            )
            _need(observed == final and incarnation == last_incarnation)
            _need(await _observe(owner, after_pins, script) == final)
            last, _ = _prepare(after_pins, *inputs)
            owner_tools._same_source(prepared, last)
            return _receipt(pins, first, second, before, observed, status="PASS")
    except (
        OwnerProfileUpgrade0061CommitUnknown,
        OwnerProfileUpgrade0061ReadbackRequired,
    ):
        raise
    except BaseException:  # noqa: BLE001 -- fixed stage, no credential text.
        if committed:
            raise OwnerProfileUpgrade0061ReadbackRequired(
                "owner_profile_0061_committed_readback_required"
            ) from None
        raise OwnerProfileUpgrade0061Refused(stage) from None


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
        == {"schema", *OwnerProfileUpgrade0061PinsV1.__dataclass_fields__}
        and value["schema"] == PINS_SCHEMA
        and type(value["route"]) is dict
        and value["route"].keys() == route.OwnerRoutePinsV1.__dataclass_fields__.keys()
        and type(value["role_names"]) is list
        and type(value["role_oids"]) is list
    )
    fields = {
        key: value[key] for key in OwnerProfileUpgrade0061PinsV1.__dataclass_fields__
    }
    fields.update(
        route=route.OwnerRoutePinsV1(**value["route"]),
        role_names=tuple(value["role_names"]),
        role_oids=tuple(value["role_oids"]),
    )
    pins = OwnerProfileUpgrade0061PinsV1(**fields)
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
            install_reviewed_owner_profile_0061_v1(
                _load_pins(args.reviewed_pins_file, args.reviewed_pins_sha256),
                owner_dsn_file=args.owner_dsn_file,
                ca_file=args.ca_file,
                source_archive_file=args.source_archive_file,
                confirmation=args.confirmation,
            )
        )
    except OwnerProfileUpgrade0061CommitUnknown:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0061_commit_unknown_do_not_retry"}'
        )
        return 3
    except OwnerProfileUpgrade0061ReadbackRequired:
        print(
            '{"status":"INCOMPLETE","code":"owner_profile_0061_committed_readback_required"}'
        )
        return 4
    except OwnerProfileUpgrade0061Refused as exc:
        print(
            canonical(
                {"status": "REFUSED", "code": str(exc), "stage": exc.stage}
            ).decode("ascii")
        )
        return 1
    except BaseException:  # noqa: BLE001 -- fixed CLI outcome only.
        print('{"status":"REFUSED","code":"owner_profile_0061_refused"}')
        return 1
    print(canonical(result).decode("ascii"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
