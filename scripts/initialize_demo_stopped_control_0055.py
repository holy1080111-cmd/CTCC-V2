"""Initialize a missing account Stop on an already stopped, granted DB0055.

The account is selected by a signed Demo read. This command never creates
roles, replaces existing state, approves execution, or runs a migration.
"""

import asyncio
import json
from contextlib import AsyncExitStack
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

from app.core import native_role_preflight_v1 as identities
from app.core.native_stopped_control_genesis_0056_v1 import (
    _command_id,
    _exact_genesis_event,
)
from app.database.models.demo_control import DemoAccountControl
from app.database.repositories.demo_control import DemoControlRepository as repository
from app.demo_automation import native_server_selectors_v2 as selectors
from app.demo_automation.native_source_only_v1 import _dispose, _settings
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_qualification.demo_control import ControlScope, stopped_genesis
from scripts import native_owner_upgrade_0056_v1 as owner56
from scripts import native_owner_upgrade_0057_v1 as shared

_JOURNAL_SIZE = text("SELECT count(*) FROM public.demo_control_journal")


async def _check_owner(connection, pins, owner_identity, *, read_only):
    await owner56._marker_safe_v2(connection, pins)
    owner56._checked_profile(
        tuple((await connection.execute(owner56._PROFILE_SQL)).one()),
        pins.route,
        "0055",
        read_only=read_only,
    )
    owner56._need(
        await identities._identity(connection, pins.route.owner) == owner_identity
    )
    await owner56._catalog_v2(connection, pins, "0055", read_only=read_only)


async def _readback(owner, pins, owner_identity, scope):
    async with owner56._marker_checked_v2(owner, pins) as connection:
        await _check_owner(connection, pins, owner_identity, read_only=True)
        local = await shared._local(connection)
        owner56._need(
            len(local["controls"]) == 1 and await connection.scalar(_JOURNAL_SIZE) == 1
        )
        async with AsyncSession(bind=connection) as session:
            row = await session.get(
                DemoAccountControl, (scope.environment, scope.account_id)
            )
            state, event = await repository._snapshot(session, row)
            owner56._need(event == _exact_genesis_event(scope, state))
        return state, event, local["automation"]


async def _create_once(owner, pins, owner_identity, selection, scope, verify_inputs):
    committed = False
    try:
        async with AsyncExitStack() as stack:
            session = await stack.enter_async_context(
                AsyncSession(bind=owner, expire_on_commit=False)
            )
            transaction = await stack.enter_async_context(session.begin())
            connection = await session.connection()
            for statement in owner56._OWNER_SETTINGS:
                await connection.exec_driver_sql(statement)
            await owner56._marker_safe_v2(connection, pins)
            await connection.execute(owner56._OWNER_LOCK)
            await connection.exec_driver_sql(owner56._LOCK_REVISION)
            await shared._relations(connection, lock=True)
            await _check_owner(connection, pins, owner_identity, read_only=False)
            before = await shared._read_local(connection)
            shared._validate_missing_account_stop(before)
            owner56._need(await connection.scalar(_JOURNAL_SIZE) == 0)
            owner56._need(await repository._locked(session, scope) is None)
            state = stopped_genesis(
                scope,
                await connection.scalar(text("SELECT pg_catalog.clock_timestamp()")),
            )
            verify_inputs()
            selectors._record(selection)
            event = await repository._store(
                session,
                None,
                state,
                command_id=_command_id(scope),
                action="estop",
                previous_sha256=None,
            )
            owner56._need(event == _exact_genesis_event(scope, state))
            after = await shared._local(connection)
            owner56._need(
                len(after["controls"]) == 1
                and before["automation"] == after["automation"]
                and await connection.scalar(_JOURNAL_SIZE) == 1
            )
            verify_inputs()
            selectors._record(selection)
            try:
                await transaction.commit()
            except BaseException:  # noqa: BLE001 -- uncertain commit is terminal.
                raise owner56.NativeOwnerUpgradeCommitUnknown() from None
            committed = True
    except BaseException:
        if committed:
            raise owner56.NativeOwnerUpgradePostcommitIncomplete() from None
        raise
    return state, event, before["automation"]


async def _operate(owner, pins, selection, verify_inputs, *, reconcile_only):
    owner56._need(type(reconcile_only) is bool)
    entry = selectors._record(selection)
    owner56._need(entry["purpose_0056"] is None and entry["source_roles_0056"] is None)
    scope = ControlScope("demo", selection.scope_config.expected_uid)
    roles = await owner56._role_observation_v2(entry["factories"], owner, pins, "0055")
    verify_inputs()
    selectors._record(selection)
    expected = None
    if not reconcile_only:
        expected = await _create_once(
            owner, pins, roles[1], selection, scope, verify_inputs
        )
    try:
        first = await _readback(owner, pins, roles[1], scope)
        second = await _readback(owner, pins, roles[1], scope)
        owner56._need(first == second and (expected is None or first == expected))
        owner56._need(
            await owner56._role_observation_v2(entry["factories"], owner, pins, "0055")
            == roles
        )
        verify_inputs()
        selectors._record(selection)
    except BaseException:
        if expected is not None:
            raise owner56.NativeOwnerUpgradePostcommitIncomplete() from None
        raise
    return {
        "status": "DB0055_STOPPED_CONTROL_VERIFIED",
        "database_head": "0055",
        "independent_readbacks": 2,
        "commit_attempts": int(not reconcile_only),
        "emergency_stop": True,
        "armed": False,
        "account_complete": False,
        "execution_authority": False,
    }


async def _run(args):
    def prepare():
        pins = owner56._load_upgrade_pins_v2(
            args.reviewed_pins_file, args.reviewed_pins_sha256
        )
        owner56._require_positive_private_file_v2(args.owner_dsn_file)
        prepared = owner56._prepared(
            owner56._upgrade_pins_v2(pins),
            args.owner_dsn_file,
            args.ca_file,
            args.source_archive_file,
        )[0]
        return pins, prepared

    pins, route = prepare()
    settings = _settings(args.instrument)
    owner56._need(settings.ctcc_native_pg_tls_ca_sha256 == pins.route.ca_sha256)

    def verify_inputs():
        current, prepared = prepare()
        owner56._need(
            current == pins
            and prepared.url == route.url
            and prepared.route_sha256 == route.route_sha256
            and prepared.manifest_sha256 == route.manifest_sha256
            and prepared.migration_sha256 == route.migration_sha256
            and _settings(args.instrument) is settings
        )

    prior = await owner56.preflight_owner_route_0056_v1(
        pins.route, owner_dsn_file=args.owner_dsn_file, ca_file=args.ca_file
    )
    owner56._checked_preflight(prior, route, pins.route)
    owner = create_async_engine(
        route.url,
        poolclass=NullPool,
        hide_parameters=True,
        connect_args={
            "ssl": route.tls,
            "timeout": 10,
            "server_settings": {"default_transaction_read_only": "on"},
        },
    )
    selection = factories = result = None
    try:
        client = OkxDemoPrivateRestClient(settings=settings)
        with client.pinned_read_session() as lease:
            selection = await selectors.select_configured_demo_identity_v2(
                private_client=client,
                read_session=lease,
                instrument_ids=(args.instrument,),
                source_only_role_preflight=True,
            )
            factories = selectors._SELECTIONS[selection]["factories"]
            result = await _operate(
                owner,
                pins,
                selection,
                verify_inputs,
                reconcile_only=args.reconcile_only,
            )
    except BaseException:
        if result is not None and not args.reconcile_only:
            raise owner56.NativeOwnerUpgradePostcommitIncomplete() from None
        raise
    finally:
        try:
            try:
                await _dispose(selection, factories)
            finally:
                await owner.dispose()
        except BaseException:
            if result is not None and not args.reconcile_only:
                raise owner56.NativeOwnerUpgradePostcommitIncomplete() from None
            raise
    return result


def main(argv=None):
    parser = owner56._PrivateParser(add_help=False, allow_abbrev=False)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--create-stopped-control-0055", action="store_true")
    actions.add_argument("--reconcile-only", action="store_true")
    parser.add_argument("--reviewed-pins-file", type=Path, required=True)
    parser.add_argument("--reviewed-pins-sha256", required=True)
    parser.add_argument("--owner-dsn-file", type=Path, required=True)
    parser.add_argument("--ca-file", type=Path, required=True)
    parser.add_argument("--source-archive-file", type=Path, required=True)
    parser.add_argument("--instrument", required=True)
    try:
        result = asyncio.run(_run(parser.parse_args(argv)))
    except owner56.NativeOwnerUpgradeCommitUnknown:
        print('{"status":"INCOMPLETE","code":"commit_unknown_reconcile_only"}')
        return 3
    except owner56.NativeOwnerUpgradePostcommitIncomplete:
        print('{"status":"INCOMPLETE","code":"readback_required_reconcile_only"}')
        return 4
    except BaseException:  # noqa: BLE001 -- fixed output for all private input failures.
        print('{"status":"REFUSED","code":"stopped_control_0055_refused"}')
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
