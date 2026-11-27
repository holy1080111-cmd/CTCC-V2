"""Build one fresh isolated Paper database, separately from normal startup."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import re
import secrets
import ssl
from contextlib import AsyncExitStack
from pathlib import Path

import asyncpg
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.exc import DBAPIError

from app.core.owned_paper58_runtime_v1 import Paper58DatabaseBinding, _engine
from app.database.native_pg_tls_v1 import verified_native_pg_tls_context_v1
from scripts import canonical0055_catalog_reference_v1 as canonical55
from scripts import current_contract_source_scopes_v1 as scopes
from scripts import native_owner_heap_am_v1 as storage
from scripts import paper58_catalog_reference_v1 as paper58
from scripts.paper58_actor_acl_v1 import require_restricted_actor_inventory_data_v1
from scripts.paper58_actor_inventory_sql_v1 import (
    CONTROL_ACL_SQL,
    capture_restricted_actor_inventory_data_v1,
)
from scripts.paper58_actor_overlay_v1 import (
    capture_fresh_unpinned_postprovision_owner_v1,
)
from scripts.paper58_owner_preflight_v1 import (
    capture_fresh_unpinned_preprovision_owner_v1,
)
from scripts.paper58_source_coverage_v1 import TABLE_PRIVILEGES

_HOST, _PORT = "postgres", 5432
_ADMIN = "ctcc"
_DATABASE = "ctcc_paper"
_OWNER = "ctcc_paper_owner"
_ACTOR = "ctcc_paper_actor"
_HBA_PATH = "/run/ctcc-postgres-tls/pg_provision_hba.conf"
_PASSWORD = re.compile(r"[A-Za-z0-9_-]{43,96}\Z", re.ASCII)
_OWNER_FLAGS = (True, False, False, False, True, False, False)
_ACTOR_FLAGS = (False, False, False, False, True, False, False)
_PROVISION_LOCK = 0x435443435050524F


class Paper58DatabaseProvisionRefused(RuntimeError):
    """Only a fixed provisioning phase may leave the credential boundary."""


def _need(condition):
    if not condition:
        raise Paper58DatabaseProvisionRefused(
            "paper58_database_provision_refused"
        ) from None


def _upgrade(connection, graph, *, previous, target):
    import app.database.models  # noqa: F401 -- Real migration naming context.
    from app.database.base import Base

    _need(graph.get_heads() == ["0058"])
    _need(MigrationContext.configure(connection).get_current_heads() == previous)
    context = MigrationContext.configure(
        connection,
        opts={
            "fn": lambda heads, _: graph._upgrade_revs(target, heads),
            "target_metadata": Base.metadata,
            "compare_type": True,
        },
    )
    with Operations.context(context), context.begin_transaction():
        context.run_migrations()
    _need(MigrationContext.configure(connection).get_current_heads() == (target,))


def upgrade_fresh_canonical55_v1(connection):
    scope = scopes.database0055_source_scope(canonical55.ROOT)
    _need(scope.actual_source_head == "0058")
    config = Config(str(canonical55.ROOT / "alembic.ini"))
    config.set_main_option("path_separator", "os")
    config.set_main_option("script_location", str(canonical55.ROOT / "migrations"))
    _upgrade(
        connection, ScriptDirectory.from_config(config), previous=(), target="0055"
    )
    _need(
        scopes.verify_database_scope(connection, canonical55.ROOT, scope)[
            "database_head"
        ]
        == "0055"
    )


def upgrade_fresh_original55_to58_v1(connection):
    graph = ScriptDirectory(str(paper58.source.ROOT / "migrations"))
    _upgrade(connection, graph, previous=("0055",), target="0058")


async def observe_fresh_native55_predecessor_v1(owner, *, authenticate=None):
    from app.domain import collector_current_0055_catalog_v1 as native55

    async with owner.connect() as connection, connection.begin():
        for statement in (
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY",
            "SET LOCAL search_path TO pg_catalog, public, pg_temp",
            "SET LOCAL TIME ZONE 'UTC'",
            "SET LOCAL synchronous_commit='on'",
            "SET LOCAL lock_timeout='1000ms'",
            "SET LOCAL statement_timeout='30000ms'",
        ):
            await connection.exec_driver_sql(statement)
        if authenticate is not None:
            await authenticate(connection)
        await storage.lock_native_owner_marker_v1(connection)
        for statement in paper58.raw_safety_queries_v1():
            _need(await connection.scalar(text(statement)) is True)
        names = tuple(
            (
                await connection.execute(
                    text("""
            SELECT c.relname::pg_catalog.text FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='public' AND c.relkind='r'
            ORDER BY c.relname COLLATE pg_catalog."C"
        """)
                )
            ).scalars()
        )
        _need(48 < len(names) <= 105)
        _need(
            all(type(name) is str and paper58._NAME.fullmatch(name) for name in names)
        )
        await connection.exec_driver_sql(
            "LOCK TABLE "
            + ",".join('public."' + name + '"' for name in names)
            + " IN ACCESS SHARE MODE NOWAIT"
        )
        await storage.require_native_owner_storage_v1(connection)
        for statement in paper58.raw_safety_queries_v1():
            _need(await connection.scalar(text(statement)) is True)
        raw = await connection.scalar(text(native55.OWNER_CATALOG_SQL))
        _need(raw == await connection.scalar(text(native55.OWNER_CATALOG_SQL)))
        observed = native55.verify_actual_owner_catalog(raw)
        _need(observed["native_definitions_sha256"] == native55._required_baseline())
        _need(observed["native_baseline_admission"] is True)
        return raw, observed


def _dsn(database, role, password):
    return URL.create("postgresql+asyncpg", role, password, _HOST, _PORT, database)


async def _tcp_ready(engine, seconds):
    async with asyncio.timeout(seconds):
        while True:
            try:
                async with engine.connect() as connection:
                    _need(await connection.scalar(text("SELECT 1")) == 1)
                return
            except (
                ConnectionRefusedError,
                TimeoutError,
                asyncpg.CannotConnectNowError,
            ):
                pass
            except DBAPIError as error:
                if getattr(error.orig, "sqlstate", None) != "57P03":
                    raise
            await asyncio.sleep(0.1)


async def _route(connection, tls, *, database, role):
    row = (
        await connection.execute(
            text("""
        SELECT current_user::text, session_user::text, current_database(), system_user,
               current_setting('server_version_num'), inet_server_port(), pg_is_in_recovery(),
               pg_postmaster_start_time(), d.oid::bigint, d.datdba::bigint, r.oid::bigint,
               EXISTS(SELECT 1 FROM pg_catalog.pg_stat_ssl WHERE pid=pg_backend_pid() AND ssl)
          FROM pg_catalog.pg_database d JOIN pg_catalog.pg_roles r ON r.rolname=current_user
         WHERE d.datname=current_database()
    """)
        )
    ).one()
    _need(
        row[:7]
        == (role, role, database, f"scram-sha-256:{role}", "170011", _PORT, False)
    )
    _need(
        row[11] is True
        and all(type(oid) is int and 0 < oid < 2**32 for oid in row[8:11])
    )
    transport = (await connection.get_raw_connection()).driver_connection._transport
    session_tls = transport.get_extra_info("ssl_object")
    peer = transport.get_extra_info("peername")
    _need(
        type(session_tls) is ssl.SSLObject
        and session_tls.context is tls
        and session_tls.server_hostname == _HOST
        and type(peer) is tuple
        and len(peer) in (2, 4)
    )
    certificate = session_tls.getpeercert(binary_form=True)
    _need(type(certificate) is bytes and bool(certificate) and peer[1] == _PORT)
    return (row[7], peer, hashlib.sha256(certificate).digest()), tuple(row[8:11])


async def _system_sha(connection):
    actual = await connection.scalar(
        text("SELECT system_identifier::text FROM pg_catalog.pg_control_system()")
    )
    _need(type(actual) is str and actual.isascii() and actual.isdecimal())
    return hashlib.sha256(actual.encode("ascii")).hexdigest()


async def _closed_hba(connection):
    settings = (
        await connection.execute(
            text("""
        SELECT current_setting('hba_file'), current_setting('ssl'),
               current_setting('password_encryption'), current_setting('ssl_min_protocol_version')
    """)
        )
    ).one()
    _need(settings == (_HBA_PATH, "on", "scram-sha-256", "TLSv1.2"))
    observed = (
        await connection.execute(
            text("""
        SELECT rule_number, file_name, line_number, type, database, user_name, address,
               netmask, auth_method, options, error
          FROM pg_catalog.pg_hba_file_rules ORDER BY rule_number
    """)
        )
    ).all()
    _need(
        tuple(map(tuple, observed))
        == (
            (
                1,
                _HBA_PATH,
                1,
                "local",
                ["all"],
                [_ADMIN],
                None,
                None,
                "scram-sha-256",
                None,
                None,
            ),
            (
                2,
                _HBA_PATH,
                2,
                "hostssl",
                [_ADMIN],
                [_ADMIN],
                "all",
                None,
                "scram-sha-256",
                None,
                None,
            ),
            (
                3,
                _HBA_PATH,
                3,
                "hostssl",
                [_DATABASE],
                [_OWNER, _ACTOR],
                "all",
                None,
                "scram-sha-256",
                None,
                None,
            ),
        )
    )


async def _roles_and_databases_are_fresh(connection):
    databases = (
        await connection.execute(
            text(
                'SELECT datname::text, datdba::bigint FROM pg_catalog.pg_database ORDER BY datname COLLATE "C"'
            )
        )
    ).all()
    _need(
        tuple(map(tuple, databases))
        == ((_ADMIN, 10), ("postgres", 10), ("template0", 10), ("template1", 10))
    )
    _need(
        await connection.scalar(
            text("""
        SELECT NOT EXISTS(SELECT 1 FROM pg_catalog.pg_roles WHERE oid>=16384)
           AND EXISTS(SELECT 1 FROM pg_catalog.pg_authid WHERE oid=10 AND rolname='ctcc'
                       AND rolsuper AND rolinherit AND rolcreaterole AND rolcreatedb
                       AND rolcanlogin AND rolreplication AND rolbypassrls
                       AND rolpassword LIKE 'SCRAM-SHA-256$%')
    """)
        )
        is True
    )


async def _empty_database(connection):
    _need(
        await connection.scalar(
            text("""
        SELECT NOT EXISTS(SELECT 1 FROM pg_catalog.pg_class WHERE relnamespace='public'::regnamespace)
           AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_proc WHERE pronamespace='public'::regnamespace)
           AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_namespace
                          WHERE nspname NOT IN ('pg_catalog','pg_toast','information_schema','public'))
    """)
        )
        is True
    )


def _scram_verifier(password):
    # Inputs are restricted to plain ASCII. No SASLprep transformation is needed.
    salt = secrets.token_bytes(16)
    salted = hashlib.pbkdf2_hmac("sha256", password.encode("ascii"), salt, 4096)
    stored = hashlib.sha256(hmac.digest(salted, b"Client Key", "sha256")).digest()
    server = hmac.digest(salted, b"Server Key", "sha256")
    salt, stored, server = (
        base64.b64encode(value).decode("ascii") for value in (salt, stored, server)
    )
    return f"SCRAM-SHA-256$4096:{salt}${stored}:{server}"


async def _create_role(connection, name, password):
    _need(name in (_OWNER, _ACTOR))
    flags = _OWNER_FLAGS if name == _OWNER else _ACTOR_FLAGS
    capability = "SUPERUSER" if name == _OWNER else "NOSUPERUSER"
    verifier = _scram_verifier(password)
    # Bind a verifier, not the password. Suppress error/parameter logging in
    # this short role-creation transaction, including server DO context.
    for statement in (
        "SET LOCAL log_statement='none'",
        "SET LOCAL log_min_messages='panic'",
        "SET LOCAL log_min_error_statement='panic'",
        "SET LOCAL log_parameter_max_length=0",
        "SET LOCAL log_parameter_max_length_on_error=0",
        "CREATE TEMP TABLE paper58_role_secret(name text, verifier text) ON COMMIT DROP",
    ):
        await connection.exec_driver_sql(statement)
    await connection.execute(
        text("INSERT INTO pg_temp.paper58_role_secret VALUES (:name,:verifier)"),
        {
            "name": name,
            "verifier": verifier,
        },
    )
    await connection.exec_driver_sql(f"""
        DO $paper$
        DECLARE role_name text; stored_verifier text;
        BEGIN
          SELECT name, verifier INTO STRICT role_name, stored_verifier
          FROM pg_temp.paper58_role_secret;
          EXECUTE pg_catalog.format('CREATE ROLE %I LOGIN {capability} NOINHERIT NOCREATEROLE NOCREATEDB NOREPLICATION NOBYPASSRLS PASSWORD %L', role_name, stored_verifier);
        END $paper$
    """)
    row = (
        await connection.execute(
            text("""
        SELECT r.oid::bigint, r.rolsuper,r.rolinherit,r.rolcreaterole,r.rolcreatedb,
               r.rolcanlogin,r.rolreplication,r.rolbypassrls,r.rolpassword=:verifier,
               NOT EXISTS(SELECT 1 FROM pg_catalog.pg_auth_members m
                          WHERE r.oid IN (m.roleid,m.member,m.grantor))
          FROM pg_catalog.pg_authid r WHERE r.rolname=:name
    """),
            {"name": name, "verifier": verifier},
        )
    ).one()
    _need(
        type(row[0]) is int
        and 16384 <= row[0] < 2**32
        and row[1:] == (*flags, True, True)
    )
    return row[0]


async def _grant_paper(connection):
    before = (await connection.execute(text(CONTROL_ACL_SQL))).mappings().one()
    _need(
        before["changed_from_initial"] is False
        and before["public_execute"] is before["initial_public_execute"]
    )
    for statement in (
        "REVOKE EXECUTE ON FUNCTION pg_catalog.pg_control_system() FROM PUBLIC",
        f"REVOKE TEMPORARY ON DATABASE {_DATABASE} FROM PUBLIC",
        f"GRANT CONNECT ON DATABASE {_DATABASE} TO {_ACTOR}",
        "REVOKE CREATE ON SCHEMA public FROM PUBLIC",
        f"GRANT USAGE ON SCHEMA public TO {_ACTOR}",
        "REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA public FROM PUBLIC",
    ):
        await connection.exec_driver_sql(statement)
    for table, privileges in TABLE_PRIVILEGES:
        await connection.exec_driver_sql(
            f'GRANT {", ".join(privileges)} ON TABLE public."{table}" TO {_ACTOR}'
        )
    after = (await connection.execute(text(CONTROL_ACL_SQL))).mappings().one()
    _need(
        after["owner_only"] is True
        and after["public_execute"] is False
        and after["changed_from_initial"] is before["public_execute"]
    )


async def _reject_route(password, tls, expected):
    try:
        connection = await asyncpg.connect(
            host=_HOST,
            port=_PORT,
            database=_DATABASE,
            user=_ACTOR,
            password=password,
            ssl=tls,
            timeout=5,
        )
    except expected:
        return
    await connection.close()
    _need(False)


async def provision_fresh_paper58_database_v1(
    *,
    admin_password: str,
    owner_password: str,
    actor_password: str,
    ca_file: Path,
    ca_sha256: str,
    tls_start_budget_seconds: float = 45,
) -> tuple[Paper58DatabaseBinding, str, str]:
    """Provision once on the dedicated, new TLS/SCRAM cluster. Never clean or retry writes."""
    stage = "inputs"
    try:
        passwords = (admin_password, owner_password, actor_password)
        _need(
            all(
                type(value) is str and _PASSWORD.fullmatch(value) for value in passwords
            )
        )
        _need(len(set(passwords)) == len(passwords))
        _need(
            type(tls_start_budget_seconds) in (int, float)
            and 0 < tls_start_budget_seconds <= 120
        )
        tls = verified_native_pg_tls_context_v1(ca_file, ca_sha256)
        admin_url = _dsn(_ADMIN, _ADMIN, admin_password)
        owner_url = _dsn(_DATABASE, _OWNER, owner_password)
        actor_url = _dsn(_DATABASE, _ACTOR, actor_password)
        async with AsyncExitStack() as resources:
            admin, owner, actor = (
                _engine(url, tls, search_path="pg_catalog")
                for url in (admin_url, owner_url, actor_url)
            )
            for engine in (admin, owner, actor):
                resources.push_async_callback(engine.dispose)
            stage = "tcp_readiness"
            await _tcp_ready(admin, tls_start_budget_seconds)
            async with admin.connect() as bootstrap:
                stage = "fresh_bootstrap"
                async with bootstrap.begin():
                    (
                        generation,
                        (admin_db_oid, database_owner, observed_admin),
                    ) = await _route(bootstrap, tls, database=_ADMIN, role=_ADMIN)
                    _need(database_owner == observed_admin == 10)
                    _need(
                        await bootstrap.scalar(
                            text("SELECT pg_catalog.pg_try_advisory_lock(:key)"),
                            {"key": _PROVISION_LOCK},
                        )
                        is True
                    )
                    await _closed_hba(bootstrap)
                    system = await _system_sha(bootstrap)
                    await _roles_and_databases_are_fresh(bootstrap)
                    await _empty_database(bootstrap)
                    stage = "create_owner"
                    owner_oid = await _create_role(bootstrap, _OWNER, owner_password)
                stage = "create_database"
                await bootstrap.execution_options(isolation_level="AUTOCOMMIT")
                await bootstrap.exec_driver_sql(
                    f"CREATE DATABASE {_DATABASE} OWNER {_OWNER} TEMPLATE template0"
                )
                expected_database_oid = None

                async def owner_identity(connection):
                    (
                        observed_generation,
                        (database_oid, owner_role, login_role),
                    ) = await _route(connection, tls, database=_DATABASE, role=_OWNER)
                    _need(
                        observed_generation == generation
                        and owner_role == login_role == owner_oid
                        and database_oid >= 16384
                    )
                    _need(
                        expected_database_oid is None
                        or expected_database_oid == database_oid
                    )
                    _need(await _system_sha(connection) == system)
                    return database_oid

                stage = "canonical55"
                async with owner.begin() as connection:
                    database_oid = await owner_identity(connection)
                    expected_database_oid = database_oid
                    await _empty_database(connection)
                    await connection.exec_driver_sql(
                        "SET LOCAL search_path TO public, pg_catalog, pg_temp"
                    )
                    await connection.run_sync(upgrade_fresh_canonical55_v1)
                stage = "native55_predecessor"
                await observe_fresh_native55_predecessor_v1(
                    owner, authenticate=owner_identity
                )
                stage = "canonical58"
                async with owner.begin() as connection:
                    _need(await owner_identity(connection) == database_oid)
                    await connection.exec_driver_sql(
                        "SET LOCAL search_path TO public, pg_catalog, pg_temp"
                    )
                    await connection.run_sync(upgrade_fresh_original55_to58_v1)
                stage = "preprovision_catalog"
                async with owner.begin() as connection:
                    await connection.exec_driver_sql(
                        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY"
                    )
                    _need(await owner_identity(connection) == database_oid)
                    await capture_fresh_unpinned_preprovision_owner_v1(connection)
                stage = "actor_grants"
                async with owner.begin() as connection:
                    _need(await owner_identity(connection) == database_oid)
                    actor_oid = await _create_role(connection, _ACTOR, actor_password)
                    await _grant_paper(connection)
                stage = "role_and_catalog_readback"
                async with owner.begin() as held, actor.begin() as restricted:
                    for connection in (held, restricted):
                        await connection.exec_driver_sql(
                            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY"
                        )
                    _need(await owner_identity(held) == database_oid)
                    (
                        _,
                        projected,
                        _,
                    ) = await capture_fresh_unpinned_postprovision_owner_v1(
                        held, actor_oid=actor_oid, actor_name=_ACTOR
                    )
                    _need(
                        await _route(restricted, tls, database=_DATABASE, role=_ACTOR)
                        == (generation, (database_oid, owner_oid, actor_oid))
                    )
                    inventory = await capture_restricted_actor_inventory_data_v1(
                        restricted
                    )
                    require_restricted_actor_inventory_data_v1(
                        inventory,
                        preprovision_catalog=projected,
                        actor_oid=actor_oid,
                        actor_name=_ACTOR,
                    )
                stage = "rejected_routes"
                await _reject_route(owner_password, tls, asyncpg.InvalidPasswordError)
                await _reject_route(
                    actor_password,
                    False,
                    asyncpg.InvalidAuthorizationSpecificationError,
                )
                stage = "readback"
                _need(
                    await _route(bootstrap, tls, database=_ADMIN, role=_ADMIN)
                    == (generation, (admin_db_oid, 10, 10))
                )
                _need(await _system_sha(bootstrap) == system)
                await _closed_hba(bootstrap)
                binding = Paper58DatabaseBinding(
                    system_sha256=system,
                    database_oid=database_oid,
                    owner_oid=owner_oid,
                    actor_oid=actor_oid,
                )
            return (
                binding,
                owner_url.render_as_string(hide_password=False),
                actor_url.render_as_string(hide_password=False),
            )
    except Exception:  # noqa: BLE001 -- Private inputs and SQL never reach the caller.
        raise Paper58DatabaseProvisionRefused(
            f"paper58_database_{stage}_refused"
        ) from None
