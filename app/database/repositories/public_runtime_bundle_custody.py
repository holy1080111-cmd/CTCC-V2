"""Current raw evidence retained against a restricted application DB role.

The owner validates and redacts the complete bundle before this seam. It binds
the exact bytes and an account/provenance-envelope digest, synchronously commits,
and reads those bytes in another transaction. It does not prove native exchange
authenticity, independent custody, historical availability, WORM or DBA safety.
No settings, migration credentials or network callbacks are accepted here.
"""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import os
import re
import ssl
import threading
import time
from dataclasses import dataclass, field, replace
from datetime import datetime
from types import CodeType, FunctionType
from weakref import WeakKeyDictionary

import asyncpg
from sqlalchemy import text
from sqlalchemy.dialects.postgresql.asyncpg import (
    AsyncAdapt_asyncpg_dbapi,
    PGDialect_asyncpg,
)
from sqlalchemy.engine.create import create_engine
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.orm import Session
from sqlalchemy.pool import AsyncAdaptedQueuePool, NullPool
from sqlalchemy.util import immutabledict
from sqlalchemy.util.langhelpers import only_once

MAX_BUNDLE_BYTES = 64 * 1024 * 1024
_SHA = re.compile(r"[a-f0-9]{64}\Z")
_ID = re.compile(r"[a-f0-9]{32}\Z")
_ISSUER = object()
_RECEIPTS = WeakKeyDictionary()
_RECEIPT_LIFETIME_NS = 5_000_000_000
_BUNDLE_ID_DOMAIN = b"ctcc.public_runtime_bundle_custody.bundle_id.v1\x00"
_SAFE_CATALOG_SEARCH_PATH = "pg_catalog, public, pg_temp"
_SET_CATALOG_SEARCH_PATH_SQL = text(
    "SET LOCAL search_path = pg_catalog, public, pg_temp"
)
_CATALOG_SEARCH_PATH_SQL = text("SELECT pg_catalog.current_setting('search_path')")


def _code(function, name):
    return next(
        item
        for item in inspect.unwrap(function).__code__.co_consts
        if type(item) is CodeType and item.co_name == name
    )


_CONNECT_CODE = _code(create_engine, "connect")
_ON_CONNECT_CODE = _code(create_engine, "on_connect")
_FIRST_CONNECT_CODE = _code(create_engine, "first_connect")
_ONLY_ONCE_CODE = _code(only_once, "go")
_DIALECT_CONNECT_CODE = _code(PGDialect_asyncpg.on_connect, "connect")


def _closure(function):
    if type(function) is not FunctionType:
        return {}
    return dict(
        zip(
            function.__code__.co_freevars,
            (cell.cell_contents for cell in function.__closure__ or ()),
            strict=True,
        )
    )


def _native_connection_parameters(value, *, depth=0, budget=None):
    """Bounded native scalar/container parameters, with no caller callbacks."""
    if budget is None:
        budget = [512]
    budget[0] -= 1
    if budget[0] < 0 or depth > 8 or callable(value):
        return False
    kind = type(value)
    if value is None or kind in (str, bytes, int, float, bool):
        return True
    if kind is ssl.SSLContext:
        # Native client TLS is supported; custom debug/server callbacks are not
        # part of the reviewed execution path.
        return value._msg_callback is None and value.sni_callback is None
    if kind in (dict, immutabledict):
        return all(
            type(key) is str
            and _native_connection_parameters(member, depth=depth + 1, budget=budget)
            for key, member in value.items()
        )
    if kind in (tuple, list, set, frozenset):
        return all(
            _native_connection_parameters(member, depth=depth + 1, budget=budget)
            for member in value
        )
    return False


def _native_engine(engine):
    """Reject caller hooks, replacement creators and fake DBAPI adapters.

    This uses the pinned SQLAlchemy/asyncpg native path. Arbitrary in-process
    code replacement and hostile DBAs are outside app-role custody's scope.
    """
    if type(engine) is not AsyncEngine:
        return False
    sync, dialect, pool = engine.sync_engine, engine.dialect, engine.sync_engine.pool
    if (
        type(dialect) is not PGDialect_asyncpg
        or type(dialect.dbapi) is not AsyncAdapt_asyncpg_dbapi
        or dialect.dbapi.asyncpg is not asyncpg
        or type(pool) not in (NullPool, AsyncAdaptedQueuePool)
        or sync.get_execution_options()
        or AsyncSession.sync_session_class is not Session
        or dialect._on_connect_isolation_level == "AUTOCOMMIT"
    ):
        return False
    session_dispatch = Session(autobegin=False).dispatch
    for dispatch in (sync.dispatch, dialect.dispatch, session_dispatch):
        if any(len(getattr(dispatch, name)) for name in dispatch._event_names):
            return False
    if any(
        len(getattr(pool.dispatch, name))
        for name in pool.dispatch._event_names
        if name != "connect"
    ):
        return False
    creator = pool._creator
    scope = _closure(creator)
    if (
        type(creator) is not FunctionType
        or creator.__code__ is not _CONNECT_CODE
        or set(scope) != {"cargs_tup", "cparams", "dialect"}
        or scope["dialect"] is not dialect
        or scope["cargs_tup"] != []
        or not _native_connection_parameters(scope["cparams"])
        or any(
            name in scope["cparams"]
            for name in (
                "async_creator_fn",
                "connection_class",
                "record_class",
                "async_fallback",
                "prepared_statement_name_func",
            )
        )
    ):
        return False
    hooks = tuple(pool.dispatch.connect)
    if len(hooks) != 2:
        return False
    on_connect, once = hooks
    if (
        type(on_connect) is not FunctionType
        or on_connect.__code__ is not _ON_CONNECT_CODE
        or type(once) is not FunctionType
        or once.__code__ is not _ONLY_ONCE_CODE
    ):
        return False
    connected, first = (
        _closure(on_connect).get("do_on_connect"),
        _closure(once).get("fn"),
    )
    return (
        type(connected) is FunctionType
        and connected.__code__ is _DIALECT_CONNECT_CODE
        and _closure(connected).get("self") is dialect
        and type(first) is FunctionType
        and first.__code__ is _FIRST_CONNECT_CODE
        and _closure(first).get("dialect") is dialect
        and _closure(first).get("engine") is sync
    )


_FUNCTIONS = {
    "public_runtime_bundle_v1_guard": (
        "13e77635eb0518e5db1da94a077e8930616bd7972be6069a9ddfb5f02a3e82e6",
        False,
        "plpgsql",
        "trigger",
        False,
        "",
        "v",
    ),
    "public_runtime_bundle_v1_immutable": (
        "1daea630a98adaed8e61ac18a428189e9d216413e52b6fe5588dd35690872635",
        False,
        "plpgsql",
        "trigger",
        False,
        "",
        "v",
    ),
    "public_runtime_bundle_v1_append": (
        "d5d1586f2d4e2a5292981179a8c29710cf5f86a39ed2ec5ab3fb12ca8d2179a3",
        True,
        "plpgsql",
        "void",
        False,
        "text, text, text, bytea",
        "v",
    ),
    "public_runtime_bundle_v1_read": (
        "9dbc4008637b6a6092f893c347d60dc8608a6678db860f37daf6d1782de4705f",
        True,
        "sql",
        "public_runtime_raw_bundles_v1",
        True,
        "text",
        "s",
    ),
}
# Native PostgreSQL 17.11 deparser output from the byte-exact reviewed DB0046
# migration (schema-only probe39647583880). This is schema identity, not a
# historical/source acceptance attestation or a database-supplied expected hash.
_CONSTRAINT_DEFINITION_SHA256 = {
    "ck_public_runtime_raw_bundles_v1_content": "e09c32d8d1c64fa7bd867325b89c8fac0f7b050cd71d37649ab45fff2e17a542",
    "ck_public_runtime_raw_bundles_v1_identity": "31242ca55a04c56bb824865996239bd8064e4200c740e2e689ae882dd8c679c8",
    "pk_public_runtime_raw_bundles_v1": "6149072230c4daef7add37e0bf6fc793f7583e94d95f12627020d214f1c4cb7d",
    "uq_public_runtime_raw_bundles_v1_bundle_sha256": "53750f27830362606cde6e5e46ebc11cbb15acbd176c48c3543466bc87fe88e6",
}
_ROLE_SQL = text("""
SELECT session_user=current_user AS direct_login,
  r.oid AS login_oid,c.relowner AS owner_oid,
  c.relkind::text AS relkind,c.relpersistence::text AS relpersistence,
  c.relrowsecurity,c.relforcerowsecurity,
  r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication
    OR r.rolbypassrls AS privileged,
  EXISTS(SELECT 1 FROM pg_catalog.pg_roles x WHERE x.oid<>r.oid
    AND pg_catalog.pg_has_role(current_user,x.oid,'MEMBER')) AS other_role,
  pg_catalog.has_table_privilege(current_user,c.oid,'SELECT')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'INSERT')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'UPDATE')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'DELETE')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'TRUNCATE')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'REFERENCES')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'TRIGGER')
    OR pg_catalog.has_table_privilege(current_user,c.oid,'MAINTAIN')
    OR pg_catalog.has_any_column_privilege(current_user,c.oid,'SELECT')
    OR pg_catalog.has_any_column_privilege(current_user,c.oid,'INSERT')
    OR pg_catalog.has_any_column_privilege(current_user,c.oid,'UPDATE')
    OR pg_catalog.has_any_column_privilege(current_user,c.oid,'REFERENCES') AS table_access,
  pg_catalog.has_schema_privilege(current_user,'public','CREATE')
    OR pg_catalog.has_database_privilege(current_user,pg_catalog.current_database(),'CREATE') AS can_create,
  pg_catalog.current_setting('fsync') AS fsync,
  pg_catalog.current_setting('full_page_writes') AS full_page_writes,
  pg_catalog.current_setting('synchronous_commit') AS synchronous_commit,
  pg_catalog.current_setting('session_replication_role') AS replication_role,
  pg_catalog.pg_is_in_recovery() AS recovery,
  d.oid AS database_oid,pg_catalog.current_database() AS database_name,
  pg_catalog.inet_server_addr()::text AS server_address,
  pg_catalog.inet_server_port() AS server_port,
  pg_catalog.pg_postmaster_start_time() AS server_started
FROM pg_catalog.pg_roles r,pg_catalog.pg_class c,pg_catalog.pg_database d
WHERE r.rolname=current_user AND d.datname=pg_catalog.current_database()
  AND c.oid=pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')
""")
_FUNCTION_SQL = text("""
SELECT p.proname,p.prosrc,p.prosecdef,l.lanname,t.typname AS return_type,
  p.proretset,pg_catalog.oidvectortypes(p.proargtypes) AS argtypes,
  p.provolatile::text AS provolatile,p.proconfig,p.proowner,p.proisstrict,
  p.proparallel::text AS proparallel,p.proleakproof,
  p.prokind::text AS prokind,p.prosupport::bigint AS prosupport,
  pg_catalog.has_function_privilege(current_user,p.oid,'EXECUTE') AS can_execute,
  EXISTS(SELECT 1 FROM pg_catalog.aclexplode(COALESCE(p.proacl,
    pg_catalog.acldefault('f',p.proowner))) a
    WHERE a.grantee=0 AND a.privilege_type='EXECUTE') AS public_execute
FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
JOIN pg_catalog.pg_language l ON l.oid=p.prolang
JOIN pg_catalog.pg_type t ON t.oid=p.prorettype
WHERE n.nspname='public' AND p.proname IN ('public_runtime_bundle_v1_guard',
  'public_runtime_bundle_v1_immutable','public_runtime_bundle_v1_append',
  'public_runtime_bundle_v1_read')
""")
_TRIGGER_SQL = text("""
SELECT g.tgname,g.tgtype,g.tgenabled::text AS tgenabled,g.tgisinternal,g.tgconstraint,
  g.tgnargs,g.tgargs,g.tgqual::text AS qualification,g.tgoldtable,g.tgnewtable,
  p.proname,n.nspname,g.oid::bigint AS trigger_oid,
  g.tgrelid::bigint AS relation_oid,g.tgconstrrelid::bigint AS other_oid,
  g.tgdeferrable,g.tginitdeferred,g.tgattr::text AS attribute_numbers,
  g.tgparentid::bigint AS parent_trigger_oid,p.oid::bigint AS function_oid,
  CASE WHEN n.nspname='pg_catalog' AND p.proname IN
      ('RI_FKey_restrict_del','RI_FKey_noaction_upd')
    THEN pg_catalog.to_regprocedure('pg_catalog.'||pg_catalog.quote_ident(p.proname)||'()')::oid::bigint
    ELSE NULL END AS expected_function_oid
FROM pg_catalog.pg_trigger g JOIN pg_catalog.pg_proc p ON p.oid=g.tgfoid
JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
WHERE g.tgrelid=pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')
""")
_INCOMING_CUSTODY_FK_SQL = text("""
SELECT parent.oid::bigint AS parent_oid,lineage.oid::bigint AS lineage_oid,
  lineage.relowner::bigint AS lineage_owner,lineage.relkind::text AS lineage_kind,
  lineage.relpersistence::text AS lineage_persistence,lineage.relrowsecurity,
  lineage.relforcerowsecurity,lineage.relispartition,
  EXISTS(SELECT 1 FROM pg_catalog.pg_inherits h
    WHERE h.inhrelid=lineage.oid OR h.inhparent=lineage.oid) AS lineage_inherited,
  f.oid::bigint AS constraint_oid,f.conname,fn.nspname AS constraint_namespace,
  f.contype::text AS constraint_type,f.conrelid::bigint AS child_oid,
  f.confrelid::bigint AS target_oid,f.conkey,f.confkey,
  f.confdeltype::text AS delete_action,f.confupdtype::text AS update_action,
  f.confmatchtype::text AS match_type,f.convalidated,f.condeferrable,f.condeferred,
  f.conparentid::bigint AS parent_constraint_oid,f.conislocal,f.coninhcount,
  child.relname AS child_name,cn.nspname AS child_namespace,
  child.relowner::bigint AS child_owner,
  ca.attnum AS child_column_number,ca.attname AS child_column_name,
  pg_catalog.format_type(ca.atttypid,ca.atttypmod) AS child_column_type,
  ca.attnotnull AS child_column_notnull,ca.attidentity::text AS child_identity,
  ca.attgenerated::text AS child_generated,
  pa.attnum AS target_column_number,pa.attname AS target_column_name,
  pg_catalog.format_type(pa.atttypid,pa.atttypmod) AS target_column_type,
  pa.attnotnull AS target_column_notnull,pa.attidentity::text AS target_identity,
  pa.attgenerated::text AS target_generated,
  ca.attcollation=pa.attcollation AS matching_collation,
  f.conindid::bigint AS index_oid,pk.conindid::bigint AS expected_index_oid,
  pk.conname AS parent_pk_name,pk.convalidated AS parent_pk_validated,
  ic.relowner::bigint AS index_owner,ic.relname AS index_name,
  ixn.nspname AS index_namespace,
  i.indrelid::bigint AS index_table_oid,i.indisunique,i.indisprimary,
  i.indisvalid,i.indisready,i.indislive,
  i.indpred IS NULL AND i.indexprs IS NULL AS plain_index,
  i.indnatts=i.indnkeyatts AND i.indnkeyatts=1 AS single_key_index
FROM pg_catalog.pg_class parent
LEFT JOIN pg_catalog.pg_class lineage
  ON lineage.oid=pg_catalog.to_regclass('public.demo_collector_current_revision_lineages')
-- Enumerate EVERY incoming FK. A foreign/extra relationship is never hidden.
LEFT JOIN pg_catalog.pg_constraint f ON f.confrelid=parent.oid AND f.contype='f'
LEFT JOIN pg_catalog.pg_namespace fn ON fn.oid=f.connamespace
LEFT JOIN pg_catalog.pg_class child ON child.oid=f.conrelid
LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid=child.relnamespace
LEFT JOIN pg_catalog.pg_attribute ca ON ca.attrelid=f.conrelid
  AND ca.attname='custody_id' AND ca.attnum>0 AND NOT ca.attisdropped
LEFT JOIN pg_catalog.pg_attribute pa ON pa.attrelid=parent.oid
  AND pa.attname='bundle_id' AND pa.attnum>0 AND NOT pa.attisdropped
LEFT JOIN pg_catalog.pg_constraint pk ON pk.conrelid=parent.oid AND pk.contype='p'
LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=f.conindid
LEFT JOIN pg_catalog.pg_class ic ON ic.oid=i.indexrelid
LEFT JOIN pg_catalog.pg_namespace ixn ON ixn.oid=ic.relnamespace
WHERE parent.oid=pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')
""")

_INCOMING_CUSTODY_FK_SQL_CURRENT0054 = text("""
SELECT parent.oid::bigint AS parent_oid,lineage.oid::bigint AS lineage_oid,
  lineage.relowner::bigint AS lineage_owner,lineage.relkind::text AS lineage_kind,
  lineage.relpersistence::text AS lineage_persistence,lineage.relrowsecurity,
  lineage.relforcerowsecurity,lineage.relispartition,
  EXISTS(SELECT 1 FROM pg_catalog.pg_inherits h
    WHERE h.inhrelid=lineage.oid OR h.inhparent=lineage.oid) AS lineage_inherited,
  f.oid::bigint AS constraint_oid,f.conname,fn.nspname AS constraint_namespace,
  f.contype::text AS constraint_type,f.conrelid::bigint AS child_oid,
  f.confrelid::bigint AS target_oid,f.conkey,f.confkey,
  f.confdeltype::text AS delete_action,f.confupdtype::text AS update_action,
  f.confmatchtype::text AS match_type,f.convalidated,f.condeferrable,f.condeferred,
  f.conparentid::bigint AS parent_constraint_oid,f.conislocal,f.coninhcount,
  child.relname AS child_name,cn.nspname AS child_namespace,
  child.relowner::bigint AS child_owner,
  ca.attnum AS child_column_number,ca.attname AS child_column_name,
  pg_catalog.format_type(ca.atttypid,ca.atttypmod) AS child_column_type,
  ca.attnotnull AS child_column_notnull,ca.attidentity::text AS child_identity,
  ca.attgenerated::text AS child_generated,
  pa.attnum AS target_column_number,pa.attname AS target_column_name,
  pg_catalog.format_type(pa.atttypid,pa.atttypmod) AS target_column_type,
  pa.attnotnull AS target_column_notnull,pa.attidentity::text AS target_identity,
  pa.attgenerated::text AS target_generated,
  ca.attcollation=pa.attcollation AS matching_collation,
  f.conindid::bigint AS index_oid,pk.conindid::bigint AS expected_index_oid,
  pk.conname AS parent_pk_name,pk.convalidated AS parent_pk_validated,
  ic.relowner::bigint AS index_owner,ic.relname AS index_name,
  ixn.nspname AS index_namespace,
  i.indrelid::bigint AS index_table_oid,i.indisunique,i.indisprimary,
  i.indisvalid,i.indisready,i.indislive,
  i.indpred IS NULL AND i.indexprs IS NULL AS plain_index,
  i.indnatts=i.indnkeyatts AND i.indnkeyatts=1 AS single_key_index
FROM pg_catalog.pg_class parent
-- Enumerate EVERY incoming FK and its actual referencing relation.
LEFT JOIN pg_catalog.pg_constraint f ON f.confrelid=parent.oid AND f.contype='f'
LEFT JOIN pg_catalog.pg_class lineage ON lineage.oid=f.conrelid
LEFT JOIN pg_catalog.pg_namespace fn ON fn.oid=f.connamespace
LEFT JOIN pg_catalog.pg_class child ON child.oid=f.conrelid
LEFT JOIN pg_catalog.pg_namespace cn ON cn.oid=child.relnamespace
LEFT JOIN pg_catalog.pg_attribute ca ON ca.attrelid=f.conrelid
  AND ca.attnum=ANY(f.conkey) AND ca.attnum>0 AND NOT ca.attisdropped
LEFT JOIN pg_catalog.pg_attribute pa ON pa.attrelid=parent.oid
  AND pa.attname='bundle_id' AND pa.attnum>0 AND NOT pa.attisdropped
LEFT JOIN pg_catalog.pg_constraint pk ON pk.conrelid=parent.oid AND pk.contype='p'
LEFT JOIN pg_catalog.pg_index i ON i.indexrelid=f.conindid
LEFT JOIN pg_catalog.pg_class ic ON ic.oid=i.indexrelid
LEFT JOIN pg_catalog.pg_namespace ixn ON ixn.oid=ic.relnamespace
WHERE parent.oid=pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')
""")

_HEAD_LAYOUT_SQL = text("""
SELECT jsonb_build_object(
 'has_version',pg_catalog.to_regclass('public.alembic_version') IS NOT NULL,
 'standalone_only',
   pg_catalog.to_regclass('public.alembic_version') IS NULL
   AND pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1') IS NOT NULL
   AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_class c
     JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
     WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f')
       AND c.oid<>pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')))
""")

_HEAD_SQL = text("SELECT version_num FROM public.alembic_version")

_COLUMN_SQL = text("""
SELECT a.attname,pg_catalog.format_type(a.atttypid,a.atttypmod) AS type_name,
  a.attnotnull,a.attidentity::text AS attidentity,a.attgenerated::text AS attgenerated
FROM pg_catalog.pg_attribute a
WHERE a.attrelid=pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')
  AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum
""")
_CONSTRAINT_SQL = text("""
SELECT conname,contype::text AS contype,convalidated,condeferrable,condeferred,
  pg_catalog.pg_get_constraintdef(oid,true) AS definition,
  CASE WHEN contype IN ('p','u') THEN conkey ELSE NULL END AS key_columns,
  CASE WHEN contype IN ('p','u') THEN
    (SELECT indisvalid AND indisready AND indisunique AND indpred IS NULL
       FROM pg_catalog.pg_index WHERE indexrelid=conindid) ELSE TRUE END AS valid_index
FROM pg_catalog.pg_constraint
WHERE conrelid=pg_catalog.to_regclass('public.public_runtime_raw_bundles_v1')
""")


_DIAGNOSTIC_CATEGORIES = frozenset(
    {
        "unclassified",
        "native_factory",
        "role_query",
        "role_scope",
        "function_query",
        "function_inventory",
        "function_attributes",
        "trigger_query",
        "trigger_inventory",
        "trigger_attributes",
        "column_query",
        "column_shape",
        "constraint_query",
        "constraint_inventory",
        "constraint_attributes",
        "transaction_query",
        "poisoned",
    }
)
_ROLE_DIAGNOSTIC_CONDITIONS = (
    "role_row_present",
    "direct_login",
    "nonprivileged",
    "no_other_role",
    "owner_separation",
    "no_table_access",
    "no_create",
    "ordinary_table",
    "persistent_table",
    "no_rls",
    "no_force_rls",
    "fsync",
    "full_page_writes",
    "synchronous_commit",
    "replication_origin",
    "not_recovery",
)


class RuntimeBundleCustodyError(ValueError):
    """Generic public code plus a fixed, non-authoritative diagnostic category.

    The category never carries catalog rows, connection details or identities;
    callers cannot use it as a deployment, custody or execution capability.
    """

    __slots__ = ("__diagnostic_category", "__diagnostic_conditions")

    def __init__(
        self, code, *, diagnostic_category="unclassified", diagnostic_conditions=()
    ):
        if (
            type(diagnostic_conditions) is not tuple
            or len(diagnostic_conditions) > len(_ROLE_DIAGNOSTIC_CONDITIONS)
            or any(
                type(name) is not str or name not in _ROLE_DIAGNOSTIC_CONDITIONS
                for name in diagnostic_conditions
            )
            or len(set(diagnostic_conditions)) != len(diagnostic_conditions)
            or (
                diagnostic_conditions
                and (
                    type(diagnostic_category) is not str
                    or diagnostic_category != "role_scope"
                )
            )
        ):
            raise ValueError("runtime_bundle_diagnostic_conditions_invalid") from None
        super().__init__(code)
        self.__diagnostic_conditions = diagnostic_conditions
        self.__diagnostic_category = (
            diagnostic_category
            if type(diagnostic_category) is str
            and diagnostic_category in _DIAGNOSTIC_CATEGORIES
            else "unclassified"
        )

    @property
    def diagnostic_category(self):
        """Read-only failure grouping; never an acceptance result."""
        return self.__diagnostic_category

    @property
    def diagnostic_conditions(self):
        """Fixed failed-check names only; never row values or acceptance data."""
        return self.__diagnostic_conditions


def _failed_role_conditions(role):
    """Describe the same failed row after the original guard has denied it."""
    if role is None:
        return ("role_row_present",)
    checks = (
        ("direct_login", role.direct_login),
        ("nonprivileged", not role.privileged),
        ("no_other_role", not role.other_role),
        ("owner_separation", role.login_oid != role.owner_oid),
        ("no_table_access", not role.table_access),
        ("no_create", not role.can_create),
        ("ordinary_table", role.relkind == "r"),
        ("persistent_table", role.relpersistence == "p"),
        ("no_rls", not role.relrowsecurity),
        ("no_force_rls", not role.relforcerowsecurity),
        ("fsync", role.fsync == "on"),
        ("full_page_writes", role.full_page_writes == "on"),
        ("synchronous_commit", role.synchronous_commit == "on"),
        ("replication_origin", role.replication_role == "origin"),
        ("not_recovery", not role.recovery),
    )
    return tuple(name for name, passed in checks if not passed)


async def _catalog_query(session, statement, *, category):
    try:
        return await session.execute(statement)
    except Exception:  # noqa: BLE001 - Never expose driver/SQL connection details.
        raise RuntimeBundleCustodyError(
            "runtime_bundle_custody_unavailable", diagnostic_category=category
        ) from None


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def runtime_bundle_id_v1(*, bundle_sha256, proof_envelope_sha256) -> str:
    """Pure retained-row identity, never a custody or source capability.

    Canonical V1 bytes are the fixed domain followed by the two exact 32-byte
    digests in bundle/proof order. The first 128 SHA256 bits form the existing
    32-lowercase-hex database key. Known persisted pins can recover this key
    after an uncertain commit without repeating an append or minting a lease.
    """
    if (
        type(bundle_sha256) is not str
        or _SHA.fullmatch(bundle_sha256) is None
        or type(proof_envelope_sha256) is not str
        or _SHA.fullmatch(proof_envelope_sha256) is None
    ):
        raise RuntimeBundleCustodyError("runtime_bundle_input_invalid")
    return _sha(
        _BUNDLE_ID_DOMAIN
        + bytes.fromhex(bundle_sha256)
        + bytes.fromhex(proof_envelope_sha256)
    )[:32]


def _pins(raw, expected, proof):
    if (
        type(raw) is not bytes
        or not 1 <= len(raw) <= MAX_BUNDLE_BYTES
        or type(expected) is not str
        or _SHA.fullmatch(expected) is None
        or type(proof) is not str
        or _SHA.fullmatch(proof) is None
        or _sha(raw) != expected
    ):
        raise RuntimeBundleCustodyError("runtime_bundle_input_invalid")


def _owner():
    try:
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
    except RuntimeError:
        raise RuntimeBundleCustodyError("runtime_bundle_custody_unavailable") from None
    if task is None or task.done() or task.cancelling():
        raise RuntimeBundleCustodyError("runtime_bundle_custody_unavailable")
    return os.getpid(), threading.get_ident(), loop, task


@dataclass(frozen=True, slots=True)
class _Deployment:
    fingerprint: str
    owner: tuple = field(repr=False)


@dataclass(frozen=True, slots=True)
class RetainedRuntimeBundleReadback:
    """Exact DB readback only; constructing/replaying this grants no capability."""

    bundle_id: str
    bundle_sha256: str
    proof_envelope_sha256: str
    recorded_at: datetime
    database_readback_at: datetime
    bundle_raw: bytes = field(repr=False)
    append_backend_pid: int | None = None
    append_transaction_id: str | None = None
    readback_backend_pid: int | None = None
    readback_transaction_id: str | None = None
    execution_authority: bool = field(default=False, init=False)
    historical_availability_verified: bool = field(default=False, init=False)
    independently_protected: bool = field(default=False, init=False)


class OwnedRuntimeBundleCustodyReceipt:
    __slots__ = ("__weakref__",)

    def __init__(self, issuer):
        if issuer is not _ISSUER:
            raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")

    def __copy__(self):
        raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")

    def __deepcopy__(self, memo):
        raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")

    def __reduce_ex__(self, protocol):
        raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")


def _consume_runtime_bundle_custody_receipt(
    receipt, *, expected_bundle_sha256, expected_proof_envelope_sha256
) -> RetainedRuntimeBundleReadback:
    if type(receipt) is not OwnedRuntimeBundleCustodyReceipt:
        raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")
    state = _RECEIPTS.pop(receipt, None)
    if state is None:
        raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")
    readback, owner, issued = state
    elapsed = time.monotonic_ns() - issued
    if (
        owner != _owner()
        or not 0 <= elapsed <= _RECEIPT_LIFETIME_NS
        or type(expected_bundle_sha256) is not str
        or _SHA.fullmatch(expected_bundle_sha256) is None
        or type(expected_proof_envelope_sha256) is not str
        or _SHA.fullmatch(expected_proof_envelope_sha256) is None
        or readback.bundle_sha256 != expected_bundle_sha256
        or readback.proof_envelope_sha256 != expected_proof_envelope_sha256
        or _sha(readback.bundle_raw) != expected_bundle_sha256
    ):
        raise RuntimeBundleCustodyError("runtime_bundle_receipt_unavailable")
    return readback


def _custody_foreign_key_identity(role, triggers, incoming):
    """Exactly absent, or the frozen0053 FK plus its two native parent actions.

    All trigger rows and all incoming FKs are enumerated by their queries.
    System RI routines are bound by exact pg_catalog signature/OID; their owner
    is not confused with the application table owner. No arbitrary callback,
    private catalog row, identifier or exception text leaves this check.
    """

    def deny(category="trigger_attributes"):
        raise RuntimeBundleCustodyError(
            "runtime_bundle_custody_unavailable", diagnostic_category=category
        ) from None

    if (
        any(type(row.tgisinternal) is not bool for row in triggers)
        or len(incoming) != 1
    ):
        deny("trigger_inventory")
    internal = tuple(row for row in triggers if row.tgisinternal)
    foreign = incoming[0]
    if foreign.lineage_oid is None:
        if internal or foreign.constraint_oid is not None:
            deny("trigger_inventory")
        return ()
    integer_names = (
        "parent_oid",
        "lineage_oid",
        "constraint_oid",
        "child_oid",
        "target_oid",
        "index_oid",
        "expected_index_oid",
        "lineage_owner",
        "child_owner",
        "index_owner",
    )
    if any(
        type(getattr(foreign, name)) is not int
        or not 0 < getattr(foreign, name) < 2**32
        for name in integer_names
    ):
        deny()
    if (
        foreign.child_oid != foreign.lineage_oid
        or foreign.target_oid != foreign.parent_oid
        or foreign.lineage_owner != role.owner_oid
        or foreign.child_owner != role.owner_oid
        or foreign.index_owner != role.owner_oid
        or (foreign.lineage_kind, foreign.lineage_persistence) != ("r", "p")
        or any(
            value is not False
            for value in (
                foreign.relrowsecurity,
                foreign.relforcerowsecurity,
                foreign.relispartition,
                foreign.lineage_inherited,
            )
        )
        or (foreign.conname, foreign.constraint_namespace, foreign.constraint_type)
        != ("fk_collector_current_custody", "public", "f")
        or (foreign.child_namespace, foreign.child_name)
        != ("public", "demo_collector_current_revision_lineages")
        or (foreign.delete_action, foreign.update_action, foreign.match_type)
        != ("r", "a", "s")
        or foreign.convalidated is not True
        or foreign.condeferrable is not False
        or foreign.condeferred is not False
        or foreign.parent_constraint_oid != 0
        or foreign.conislocal is not True
        or foreign.coninhcount != 0
        or (foreign.child_column_number, foreign.target_column_number) != (15, 1)
        or foreign.conkey != [15]
        or foreign.confkey != [1]
        or (foreign.child_column_name, foreign.target_column_name)
        != ("custody_id", "bundle_id")
        or (foreign.child_column_type, foreign.target_column_type)
        != ("character varying(32)", "character varying(32)")
        or foreign.child_column_notnull is not True
        or foreign.target_column_notnull is not True
        or (
            foreign.child_identity,
            foreign.child_generated,
            foreign.target_identity,
            foreign.target_generated,
        )
        != ("", "", "", "")
        or foreign.matching_collation is not True
        or foreign.index_oid != foreign.expected_index_oid
        or foreign.parent_pk_name != "pk_public_runtime_raw_bundles_v1"
        or foreign.parent_pk_validated is not True
        or (foreign.index_namespace, foreign.index_name)
        != ("public", "pk_public_runtime_raw_bundles_v1")
        or foreign.index_table_oid != foreign.parent_oid
        or any(
            value is not True
            for value in (
                foreign.indisunique,
                foreign.indisprimary,
                foreign.indisvalid,
                foreign.indisready,
                foreign.indislive,
                foreign.plain_index,
                foreign.single_key_index,
            )
        )
    ):
        deny()
    expected = {"RI_FKey_restrict_del": 9, "RI_FKey_noaction_upd": 17}
    if len(internal) != 2 or {row.proname for row in internal} != set(expected):
        deny("trigger_inventory")
    identities = []
    for row in internal:
        if (
            type(row.trigger_oid) is not int
            or not 0 < row.trigger_oid < 2**32
            or row.tgname != "RI_ConstraintTrigger_a_" + str(row.trigger_oid)
            or row.tgtype != expected[row.proname]
            or row.tgenabled != "O"
            or row.tgisinternal is not True
            or row.tgconstraint != foreign.constraint_oid
            or row.relation_oid != foreign.parent_oid
            or row.other_oid != foreign.child_oid
            or row.nspname != "pg_catalog"
            or type(row.function_oid) is not int
            or row.function_oid <= 0
            or row.function_oid != row.expected_function_oid
            or row.tgdeferrable is not False
            or row.tginitdeferred is not False
            or row.parent_trigger_oid != 0
            or row.attribute_numbers != ""
            or row.tgnargs != 0
            or bytes(row.tgargs) != b""
            or row.qualification is not None
            or row.tgoldtable is not None
            or row.tgnewtable is not None
        ):
            deny()
        identities.append(
            (
                row.proname,
                row.trigger_oid,
                row.tgname,
                row.function_oid,
                row.tgconstraint,
                row.relation_oid,
                row.other_oid,
            )
        )
    # Pin every accepted new FK/RI identity. Drop/recreate cannot silently reuse
    # a preflight even when the replacement has an identical SQL definition.
    return (
        (
            foreign.constraint_oid,
            foreign.parent_oid,
            foreign.child_oid,
            foreign.index_oid,
            foreign.lineage_owner,
        ),
        tuple(sorted(identities)),
    )


def _custody_foreign_key_identity_current0054(role, triggers, incoming):
    """Exact actual54 two incoming FKs and all four native parent RI actions.

    The SQL row field prefix 'lineage_' is retained for finite compatibility,
    but in this query it is the ACTUAL referencing table for EACH incoming FK.
    No field is projected to a different relation or accepted through old53.
    """

    def deny(category="trigger_attributes"):
        raise RuntimeBundleCustodyError(
            "runtime_bundle_custody_unavailable", diagnostic_category=category
        ) from None

    if (
        any(type(row.tgisinternal) is not bool for row in triggers)
        or len(incoming) != 2
    ):
        deny("trigger_inventory")
    internal = tuple(row for row in triggers if row.tgisinternal)
    if (
        len(internal) != 4
        or len({row.trigger_oid for row in internal}) != 4
        or len({row.constraint_oid for row in incoming}) != 2
        or len({row.child_oid for row in incoming}) != 2
    ):
        deny("trigger_inventory")
    expected_foreign_keys = {
        "fk_collector_current_custody": (
            "demo_collector_current_revision_lineages",
            15,
            "custody_id",
        ),
        "fk_collector_issued_hwm_custody": (
            "demo_collector_issued_account_revisions",
            16,
            "hwm_custody_id",
        ),
    }
    if {row.conname for row in incoming} != set(expected_foreign_keys):
        deny("trigger_inventory")
    if {row.tgconstraint for row in internal} != {
        row.constraint_oid for row in incoming
    }:
        deny("trigger_inventory")
    accepted = []
    for foreign in incoming:
        expected_constraint = foreign.conname
        expected_table, expected_number, expected_column = expected_foreign_keys[
            expected_constraint
        ]
        local_internal = tuple(
            row for row in internal if row.tgconstraint == foreign.constraint_oid
        )
        integer_names = (
            "parent_oid",
            "lineage_oid",
            "constraint_oid",
            "child_oid",
            "target_oid",
            "index_oid",
            "expected_index_oid",
            "lineage_owner",
            "child_owner",
            "index_owner",
        )
        if any(
            type(getattr(foreign, name)) is not int
            or not 0 < getattr(foreign, name) < 2**32
            for name in integer_names
        ):
            deny()
        if (
            foreign.child_oid != foreign.lineage_oid
            or foreign.target_oid != foreign.parent_oid
            or foreign.lineage_owner != role.owner_oid
            or foreign.child_owner != role.owner_oid
            or foreign.index_owner != role.owner_oid
            or (foreign.lineage_kind, foreign.lineage_persistence) != ("r", "p")
            or any(
                value is not False
                for value in (
                    foreign.relrowsecurity,
                    foreign.relforcerowsecurity,
                    foreign.relispartition,
                    foreign.lineage_inherited,
                )
            )
            or (foreign.conname, foreign.constraint_namespace, foreign.constraint_type)
            != (expected_constraint, "public", "f")
            or (foreign.child_namespace, foreign.child_name)
            != ("public", expected_table)
            or (foreign.delete_action, foreign.update_action, foreign.match_type)
            != ("r", "a", "s")
            or foreign.convalidated is not True
            or foreign.condeferrable is not False
            or foreign.condeferred is not False
            or foreign.parent_constraint_oid != 0
            or foreign.conislocal is not True
            or foreign.coninhcount != 0
            or (foreign.child_column_number, foreign.target_column_number)
            != (expected_number, 1)
            or foreign.conkey != [expected_number]
            or foreign.confkey != [1]
            or (foreign.child_column_name, foreign.target_column_name)
            != (expected_column, "bundle_id")
            or (foreign.child_column_type, foreign.target_column_type)
            != ("character varying(32)", "character varying(32)")
            or foreign.child_column_notnull is not True
            or foreign.target_column_notnull is not True
            or (
                foreign.child_identity,
                foreign.child_generated,
                foreign.target_identity,
                foreign.target_generated,
            )
            != ("", "", "", "")
            or foreign.matching_collation is not True
            or foreign.index_oid != foreign.expected_index_oid
            or foreign.parent_pk_name != "pk_public_runtime_raw_bundles_v1"
            or foreign.parent_pk_validated is not True
            or (foreign.index_namespace, foreign.index_name)
            != ("public", "pk_public_runtime_raw_bundles_v1")
            or foreign.index_table_oid != foreign.parent_oid
            or any(
                value is not True
                for value in (
                    foreign.indisunique,
                    foreign.indisprimary,
                    foreign.indisvalid,
                    foreign.indisready,
                    foreign.indislive,
                    foreign.plain_index,
                    foreign.single_key_index,
                )
            )
        ):
            deny()
        expected = {"RI_FKey_restrict_del": 9, "RI_FKey_noaction_upd": 17}
        if len(local_internal) != 2 or {row.proname for row in local_internal} != set(
            expected
        ):
            deny("trigger_inventory")
        identities = []
        for row in local_internal:
            if (
                type(row.trigger_oid) is not int
                or not 0 < row.trigger_oid < 2**32
                or row.tgname != "RI_ConstraintTrigger_a_" + str(row.trigger_oid)
                or row.tgtype != expected[row.proname]
                or row.tgenabled != "O"
                or row.tgisinternal is not True
                or row.tgconstraint != foreign.constraint_oid
                or row.relation_oid != foreign.parent_oid
                or row.other_oid != foreign.child_oid
                or row.nspname != "pg_catalog"
                or type(row.function_oid) is not int
                or row.function_oid <= 0
                or row.function_oid != row.expected_function_oid
                or row.tgdeferrable is not False
                or row.tginitdeferred is not False
                or row.parent_trigger_oid != 0
                or row.attribute_numbers != ""
                or row.tgnargs != 0
                or bytes(row.tgargs) != b""
                or row.qualification is not None
                or row.tgoldtable is not None
                or row.tgnewtable is not None
            ):
                deny()
            identities.append(
                (
                    row.proname,
                    row.trigger_oid,
                    row.tgname,
                    row.function_oid,
                    row.tgconstraint,
                    row.relation_oid,
                    row.other_oid,
                )
            )
        accepted.append(
            (
                (
                    foreign.constraint_oid,
                    foreign.parent_oid,
                    foreign.child_oid,
                    foreign.index_oid,
                    foreign.lineage_owner,
                ),
                tuple(sorted(identities)),
            )
        )
    return tuple(sorted(accepted))


_CURRENT0055_SCHEMA_IDENTITY_SQL = text("""
SELECT jsonb_build_object(
 'head',(SELECT jsonb_agg(version_num ORDER BY version_num COLLATE "C") FROM public.alembic_version),
 'tables',(SELECT jsonb_agg(jsonb_build_object(
  'name',c.relname,'owner',c.relowner::bigint,'kind',c.relkind::text,'persistence',c.relpersistence::text,
  'rls',c.relrowsecurity,'force_rls',c.relforcerowsecurity,'partition',c.relispartition,
  'inherited',EXISTS(SELECT 1 FROM pg_inherits x WHERE x.inhrelid=c.oid OR x.inhparent=c.oid),
  'rules',EXISTS(SELECT 1 FROM pg_rewrite x WHERE x.ev_class=c.oid),
  'policies',EXISTS(SELECT 1 FROM pg_policy x WHERE x.polrelid=c.oid),
  'columns',(SELECT jsonb_agg(jsonb_build_array(a.attname,format_type(a.atttypid,a.atttypmod),a.attnotnull,
    pg_get_expr(d.adbin,d.adrelid),a.attgenerated,a.attidentity,
    CASE WHEN a.attcollation=0 THEN NULL ELSE cn.nspname||'.'||co.collname END) ORDER BY a.attnum)
    FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid=c.oid AND d.adnum=a.attnum
    LEFT JOIN pg_collation co ON co.oid=a.attcollation LEFT JOIN pg_namespace cn ON cn.oid=co.collnamespace
    WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped)) ORDER BY c.relname COLLATE "C")
  FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public'
   AND c.relname IN('demo_control_clear_acknowledgements_v2','demo_policy_counter_initializations_v1')),
 'functions',(SELECT jsonb_agg(jsonb_build_object('name',p.proname,'owner',p.proowner::bigint,
  'language',l.lanname,'arity',p.pronargs::int,'defaults',p.pronargdefaults::int,
  'returns_trigger',p.prorettype='pg_catalog.trigger'::regtype,'returns_set',p.proretset,
  'security_definer',p.prosecdef,'strict',p.proisstrict,'leakproof',p.proleakproof,
  'volatility',p.provolatile::text,'parallel',p.proparallel::text,'kind',p.prokind::text,
  'support_zero',p.prosupport=0,'config',p.proconfig,
  'source_sha256',encode(sha256(convert_to(p.prosrc,'UTF8')),'hex')) ORDER BY p.proname COLLATE "C")
  FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace JOIN pg_language l ON l.oid=p.prolang
  WHERE n.nspname='public' AND p.proname IN(
   'demo_control_state_guard','demo_control_journal_guard','demo_control_commit_guard','qualification_ledger_immutable',
   'control_clear_ack_guard_v2','control_clear_ack_commit_guard_v2','control_operator_ack_immutable_v55',
   'policy_counter_initialization_guard_v1','policy_counter_initialization_commit_guard_v1',
   'collector_issued_account_revision_guard_v1',
   'qualification_leverage_configuration_positive_guard_v55')))
""")


async def _current0055_custody_schema_identity(
    session,
    role,
    *,
    expected_head,
    report_only_0060=False,
    configuration_recovery_0061=False,
    post_configuration_0062=False,
    post_configuration_0063=False,
    post_retained_report_0064=False,
):
    """Unchanged actual55 metadata on THIS custody role, not a writer projection.

    DB0056 adds fitted-candidate tables and DB0057 changes the independent G12
    claim function. Neither changes these selected actual55 relations/functions
    or the DB0046 bundle relation. This is only the original custody carrier;
    full native admission separately checks the exact physical version graph.
    """
    from app.domain import collector_current_0055_catalog_v1 as current55

    def deny():
        raise RuntimeBundleCustodyError(
            "runtime_bundle_custody_unavailable",
            diagnostic_category="current55_schema_identity",
        ) from None

    if expected_head not in ("0055", "0056", "0057", "0058", "0059") and not (
        (expected_head == "0060" and report_only_0060 is True)
        or (expected_head == "0061" and configuration_recovery_0061 is True)
        or (expected_head == "0062" and post_configuration_0062 is True)
        or (expected_head == "0063" and post_configuration_0063 is True)
        or (expected_head == "0064" and post_retained_report_0064 is True)
    ):
        deny()
    baseline = current55._required_baseline()
    if (
        current55.FROZEN_OPERATOR_DDL_SHA256
        != "9535c233c7398c9f70d407a6c172576f251cc4d6d2cd9ce2a0e716164b69a629"
    ):
        deny()
    value = (
        await _catalog_query(
            session, _CURRENT0055_SCHEMA_IDENTITY_SQL, category="role_query"
        )
    ).scalar_one()
    if (
        type(value) is not dict
        or set(value) != {"head", "tables", "functions"}
        or value["head"] != [expected_head]
    ):
        deny()
    tables = value["tables"]
    names = {current55.operator.CLEAR_TABLE, current55.operator.COUNTER_TABLE}
    if type(tables) is not list or len(tables) != 2:
        deny()
    seen = set()
    fields = {
        "name",
        "owner",
        "kind",
        "persistence",
        "rls",
        "force_rls",
        "partition",
        "inherited",
        "rules",
        "policies",
        "columns",
    }
    for row in tables:
        if (
            type(row) is not dict
            or set(row) != fields
            or row["name"] not in names
            or row["name"] in seen
            or type(row["owner"]) is not int
            or row["owner"] != role.owner_oid
            or row["kind"] != "r"
            or row["persistence"] != "p"
            or any(
                row[key] is not False
                for key in (
                    "rls",
                    "force_rls",
                    "partition",
                    "inherited",
                    "rules",
                    "policies",
                )
            )
            or row["columns"] != current55._COLUMNS[row["name"]]
        ):
            deny()
        seen.add(row["name"])
    functions = value["functions"]
    expected = current55._source_functions()
    expected["collector_issued_account_revision_guard_v1"] = (
        current55._sha(current55._body(current55.operator.ISSUER_GUARD_SQL, "$ctcc$")),
        True,
        ["search_path=pg_catalog, pg_temp"],
        False,
    )
    if type(functions) is not list or len(functions) != len(expected):
        deny()
    seen = set()
    fields = {
        "name",
        "owner",
        "language",
        "arity",
        "defaults",
        "returns_trigger",
        "returns_set",
        "security_definer",
        "strict",
        "leakproof",
        "volatility",
        "parallel",
        "kind",
        "support_zero",
        "config",
        "source_sha256",
    }
    for row in functions:
        if (
            type(row) is not dict
            or set(row) != fields
            or row["name"] not in expected
            or row["name"] in seen
            or type(row["owner"]) is not int
            or row["owner"] != role.owner_oid
            or row["language"] != "plpgsql"
            or row["returns_trigger"] is not True
            or row["returns_set"] is not False
            or any(
                type(row[key]) is not int or row[key] != 0
                for key in ("arity", "defaults")
            )
            or row["strict"] is not False
            or row["leakproof"] is not False
            or row["support_zero"] is not True
            or row["volatility"] != "v"
            or row["parallel"] != "u"
            or row["kind"] != "f"
        ):
            deny()
        body, security, config, _public = expected[row["name"]]
        if (
            row["source_sha256"] != body
            or row["security_definer"] is not security
            or row["config"] != config
        ):
            deny()
        seen.add(row["name"])
    return baseline, _sha(repr(value).encode("utf-8"))


class RuntimeBundleCustodyRepository:
    """Explicit restricted PostgreSQL connection; one invocation owner.

    No receipt is issued by constructor, configuration, deployment preflight or
    read-only replay. Only an actual commit followed by exact native readback
    creates a receipt. A possibly committed append is never retried here.
    """

    __slots__ = ("_deployment", "_engine", "_factory", "_poisoned")

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]):
        self._factory = session_factory
        self._engine = None
        self._deployment = None
        self._poisoned = False
        self._check_factory()
        self._engine = session_factory.kw["bind"]

    def _check_factory(self):
        factory = self._factory
        engine = factory.kw.get("bind") if type(factory) is async_sessionmaker else None
        if (
            type(factory) is not async_sessionmaker
            or factory.class_ is not AsyncSession
            or not set(factory.kw) <= {"bind", "autoflush", "expire_on_commit"}
            or type(engine) is not AsyncEngine
            or engine.dialect.name != "postgresql"
            or engine.dialect.driver != "asyncpg"
            or not _native_engine(engine)
            or (self._engine is not None and engine is not self._engine)
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="native_factory",
            )

    @staticmethod
    async def _catalog(
        session,
        *,
        report_only_0060=False,
        configuration_recovery_0061=False,
        post_configuration_0062=False,
        post_configuration_0063=False,
        post_retained_report_0064=False,
    ):
        # This shared entry runs inside every controlled custody transaction,
        # before its first role/catalog query. Native caller/pooled settings
        # cannot choose the identities, operators or cast types it resolves.
        if (
            type(report_only_0060) is not bool
            or type(configuration_recovery_0061) is not bool
            or type(post_configuration_0062) is not bool
            or type(post_configuration_0063) is not bool
            or type(post_retained_report_0064) is not bool
            or sum(
                (
                    report_only_0060,
                    configuration_recovery_0061,
                    post_configuration_0062,
                    post_configuration_0063,
                    post_retained_report_0064,
                )
            )
            > 1
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if (
            report_only_0060
            or configuration_recovery_0061
            or post_configuration_0062
            or post_configuration_0063
            or post_retained_report_0064
        ) and (
            await _catalog_query(
                session,
                text("SELECT pg_catalog.current_setting('transaction_read_only')"),
                category="role_query",
            )
        ).scalar_one() != "on":
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        await _catalog_query(
            session, _SET_CATALOG_SEARCH_PATH_SQL, category="role_query"
        )
        path = (
            await _catalog_query(
                session, _CATALOG_SEARCH_PATH_SQL, category="role_query"
            )
        ).scalar_one()
        if type(path) is not str or path != _SAFE_CATALOG_SEARCH_PATH:
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        role = (
            await _catalog_query(session, _ROLE_SQL, category="role_query")
        ).one_or_none()
        if role is None or not (
            role.direct_login
            and not role.privileged
            and not role.other_role
            and role.login_oid != role.owner_oid
            and not role.table_access
            and not role.can_create
            and role.relkind == "r"
            and role.relpersistence == "p"
            and not role.relrowsecurity
            and not role.relforcerowsecurity
            and role.fsync == "on"
            and role.full_page_writes == "on"
            and role.synchronous_commit == "on"
            and role.replication_role == "origin"
            and not role.recovery
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="role_scope",
                diagnostic_conditions=_failed_role_conditions(role),
            )
        head_layout = (
            await _catalog_query(session, _HEAD_LAYOUT_SQL, category="role_query")
        ).scalar_one()
        if (
            type(head_layout) is not dict
            or set(head_layout) != {"has_version", "standalone_only"}
            or type(head_layout["has_version"]) is not bool
            or type(head_layout["standalone_only"]) is not bool
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if head_layout["has_version"]:
            migration_head = (
                await _catalog_query(session, _HEAD_SQL, category="role_query")
            ).scalar_one()
            if type(migration_head) is not str or (
                migration_head
                not in {
                    "0046",
                    "0047",
                    "0048",
                    "0049",
                    "0050",
                    "0051",
                    "0052",
                    "0053",
                    "0054",
                    "0055",
                    "0056",
                    "0057",
                    "0058",
                    "0059",
                }
                and not (migration_head == "0060" and report_only_0060)
                and not (migration_head == "0061" and configuration_recovery_0061)
                and not (migration_head == "0062" and post_configuration_0062)
                and not (migration_head == "0063" and post_configuration_0063)
                and not (migration_head == "0064" and post_retained_report_0064)
            ):
                raise RuntimeBundleCustodyError(
                    "runtime_bundle_custody_unavailable",
                    diagnostic_category="role_query",
                )
        elif head_layout["standalone_only"]:
            # Existing isolated0046 DDL component tests have no migration graph.
            # This explicit label grants no revision/native-account authority.
            migration_head = "UNVERSIONED_RAW_CUSTODY_COMPONENT_ONLY"
        else:
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if report_only_0060 and migration_head != "0060":
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if (migration_head == "0061") != configuration_recovery_0061:
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if (migration_head == "0062") != post_configuration_0062:
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if (migration_head == "0063") != post_configuration_0063:
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        if (migration_head == "0064") != post_retained_report_0064:
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="role_query"
            )
        functions = tuple(
            (
                await _catalog_query(session, _FUNCTION_SQL, category="function_query")
            ).all()
        )
        if len(functions) != len(_FUNCTIONS) or {r.proname for r in functions} != set(
            _FUNCTIONS
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="function_inventory",
            )
        for row in functions:
            expected = _FUNCTIONS[row.proname]
            actual = (
                _sha(row.prosrc.encode("utf-8")),
                row.prosecdef,
                row.lanname,
                row.return_type,
                row.proretset,
                row.argtypes,
                row.provolatile,
            )
            if (
                actual != expected
                or tuple(row.proconfig or ()) != ("search_path=pg_catalog, public",)
                or row.proowner != role.owner_oid
                or row.proisstrict
                or row.proparallel != "u"
                or row.proleakproof
                or row.prokind != "f"
                or row.prosupport != 0
                or row.public_execute
                or row.can_execute != row.proname.endswith(("_append", "_read"))
            ):
                raise RuntimeBundleCustodyError(
                    "runtime_bundle_custody_unavailable",
                    diagnostic_category="function_attributes",
                )
        triggers = tuple(
            (
                await _catalog_query(session, _TRIGGER_SQL, category="trigger_query")
            ).all()
        )
        incoming = tuple(
            (
                await _catalog_query(
                    session,
                    (
                        _INCOMING_CUSTODY_FK_SQL_CURRENT0054
                        if migration_head
                        in {
                            "0054",
                            "0055",
                            "0056",
                            "0057",
                            "0058",
                            "0059",
                            "0060",
                            "0061",
                            "0062",
                            "0063",
                            "0064",
                        }
                        else _INCOMING_CUSTODY_FK_SQL
                    ),
                    category="trigger_query",
                )
            ).all()
        )
        if migration_head in {
            "0055",
            "0056",
            "0057",
            "0058",
            "0059",
            "0060",
            "0061",
            "0062",
            "0063",
            "0064",
        }:
            current55_identity = await _current0055_custody_schema_identity(
                session,
                role,
                expected_head=migration_head,
                **({"report_only_0060": True} if report_only_0060 else {}),
                **(
                    {"configuration_recovery_0061": True}
                    if configuration_recovery_0061
                    else {}
                ),
                **(
                    {"post_configuration_0062": True} if post_configuration_0062 else {}
                ),
                **(
                    {"post_configuration_0063": True} if post_configuration_0063 else {}
                ),
                **(
                    {"post_retained_report_0064": True}
                    if post_retained_report_0064
                    else {}
                ),
            )
            # Actual55/56 add no direct custody FK. Reuse only this unchanged
            # physical two-FK/four-RI validator, never54 native admission.
            foreign_key_identity = (
                _custody_foreign_key_identity_current0054(role, triggers, incoming),
                (f"explicit_actual{migration_head}_carrier", current55_identity),
            )
        elif migration_head == "0054":
            foreign_key_identity = _custody_foreign_key_identity_current0054(
                role, triggers, incoming
            )
        else:
            if len(incoming) != 1 or (migration_head == "0053") is not (
                incoming[0].lineage_oid is not None
            ):
                raise RuntimeBundleCustodyError(
                    "runtime_bundle_custody_unavailable",
                    diagnostic_category="trigger_inventory",
                )
            foreign_key_identity = _custody_foreign_key_identity(
                role, triggers, incoming
            )
        # Keep the original three user-trigger checks exact. Nothing is removed
        # from inventory: every internal row has already been accounted for.
        triggers = tuple(row for row in triggers if row.tgisinternal is False)
        expected_triggers = {
            "public_runtime_bundle_v1_insert_guard": (
                7,
                "public_runtime_bundle_v1_guard",
            ),
            "public_runtime_bundle_v1_immutable": (
                27,
                "public_runtime_bundle_v1_immutable",
            ),
            "public_runtime_bundle_v1_no_truncate": (
                34,
                "public_runtime_bundle_v1_immutable",
            ),
        }
        if len(triggers) != 3 or {r.tgname for r in triggers} != set(expected_triggers):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="trigger_inventory",
            )
        for row in triggers:
            if (
                (row.tgtype, row.proname) != expected_triggers[row.tgname]
                or row.tgenabled != "A"
                or row.tgisinternal
                or row.tgconstraint
                or row.tgnargs
                or bytes(row.tgargs) != b""
                or row.qualification is not None
                or row.tgoldtable is not None
                or row.tgnewtable is not None
                or row.nspname != "public"
            ):
                raise RuntimeBundleCustodyError(
                    "runtime_bundle_custody_unavailable",
                    diagnostic_category="trigger_attributes",
                )
        columns = tuple(
            (await _catalog_query(session, _COLUMN_SQL, category="column_query")).all()
        )
        expected_columns = (
            ("bundle_id", "character varying(32)"),
            ("bundle_sha256", "character varying(64)"),
            ("proof_envelope_sha256", "character varying(64)"),
            ("bundle_raw", "bytea"),
            ("contract_version", "integer"),
            ("recorded_at", "timestamp with time zone"),
        )
        if tuple((r.attname, r.type_name) for r in columns) != expected_columns or any(
            not r.attnotnull or r.attidentity or r.attgenerated for r in columns
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable", diagnostic_category="column_shape"
            )
        constraints = tuple(
            (
                await _catalog_query(
                    session, _CONSTRAINT_SQL, category="constraint_query"
                )
            ).all()
        )
        expected_constraints = {
            "pk_public_runtime_raw_bundles_v1": ("p", [1]),
            "uq_public_runtime_raw_bundles_v1_bundle_sha256": ("u", [2]),
            "ck_public_runtime_raw_bundles_v1_identity": ("c", None),
            "ck_public_runtime_raw_bundles_v1_content": ("c", None),
        }
        if len(constraints) != 4 or {r.conname for r in constraints} != set(
            expected_constraints
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="constraint_inventory",
            )
        if any(
            (r.contype, r.key_columns) != expected_constraints[r.conname]
            or _sha(r.definition.encode("utf-8"))
            != _CONSTRAINT_DEFINITION_SHA256[r.conname]
            or not r.convalidated
            or r.condeferrable
            or r.condeferred
            or not r.valid_index
            for r in constraints
        ):
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="constraint_attributes",
            )
        identity = (
            migration_head,
            role.database_oid,
            role.database_name,
            role.server_address,
            role.server_port,
            role.server_started.isoformat(),
            role.login_oid,
            role.owner_oid,
        )
        if foreign_key_identity:
            identity = (*identity, foreign_key_identity)
        return _sha(repr(identity).encode("utf-8"))

    async def verify_deployment(self) -> None:
        """Read actual role/catalog/durability state before any source I/O."""
        try:
            self._check_factory()
            if self._poisoned:
                raise RuntimeBundleCustodyError(
                    "runtime_bundle_custody_unavailable", diagnostic_category="poisoned"
                )
            async with self._factory() as session, session.begin():
                await session.execute(text("SET LOCAL synchronous_commit = 'on'"))
                await session.execute(text("SET TRANSACTION READ ONLY"))
                fingerprint = await self._catalog(session)
            self._deployment = _Deployment(fingerprint, _owner())
        except RuntimeBundleCustodyError:
            raise
        except Exception:  # noqa: BLE001 - Redact native connection/catalog details.
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable",
                diagnostic_category="transaction_query",
            ) from None

    def _require_deployment(self):
        self._check_factory()
        if (
            self._poisoned
            or self._deployment is None
            or self._deployment.owner != _owner()
        ):
            raise RuntimeBundleCustodyError("runtime_bundle_custody_unavailable")
        return self._deployment

    async def _read(self, *, bundle_id, expected_sha256, proof_envelope_sha256):
        deployment = self._require_deployment()
        async with self._factory() as session, session.begin():
            await session.execute(text("SET LOCAL synchronous_commit = 'on'"))
            await session.execute(text("SET TRANSACTION READ ONLY"))
            if await self._catalog(session) != deployment.fingerprint:
                raise RuntimeBundleCustodyError("runtime_bundle_custody_unavailable")
            row = (
                await session.execute(
                    text(
                        "SELECT * FROM public.public_runtime_bundle_v1_read(:bundle_id)"
                    ),
                    {"bundle_id": bundle_id},
                )
            ).one_or_none()
            # Sample only after exact committed bytes have been read.
            sample = (
                await session.execute(
                    text(
                        "SELECT clock_timestamp() AS observed,pg_backend_pid() AS backend_pid,"
                        "pg_current_xact_id()::text AS transaction_id"
                    )
                )
            ).one()
            observed = sample.observed
        if row is None:
            raise RuntimeBundleCustodyError("runtime_bundle_readback_mismatch")
        raw = bytes(row.bundle_raw)
        _pins(raw, expected_sha256, proof_envelope_sha256)
        if (
            row.bundle_id != bundle_id
            or row.bundle_sha256 != expected_sha256
            or row.proof_envelope_sha256 != proof_envelope_sha256
            or row.contract_version != 1
            or type(row.recorded_at) is not datetime
            or row.recorded_at.tzinfo is None
            or type(observed) is not datetime
            or observed.tzinfo is None
            or row.recorded_at > observed
        ):
            raise RuntimeBundleCustodyError("runtime_bundle_readback_mismatch")
        return RetainedRuntimeBundleReadback(
            bundle_id,
            expected_sha256,
            proof_envelope_sha256,
            row.recorded_at,
            observed,
            raw,
            readback_backend_pid=sample.backend_pid,
            readback_transaction_id=sample.transaction_id,
        )

    async def seal_bundle(self, *, bundle_raw, expected_sha256, proof_envelope_sha256):
        """Append once, commit, then issue a task-bound receipt after exact readback."""
        _pins(bundle_raw, expected_sha256, proof_envelope_sha256)
        deployment = self._require_deployment()
        bundle_id = runtime_bundle_id_v1(
            bundle_sha256=expected_sha256,
            proof_envelope_sha256=proof_envelope_sha256,
        )
        attempted = False
        try:
            async with self._factory() as session, session.begin():
                await session.execute(text("SET LOCAL synchronous_commit = 'on'"))
                if await self._catalog(session) != deployment.fingerprint:
                    raise RuntimeBundleCustodyError(
                        "runtime_bundle_custody_unavailable"
                    )
                append_identity = (
                    await session.execute(
                        text(
                            "SELECT pg_backend_pid() AS backend_pid,pg_current_xact_id()::text AS transaction_id"
                        )
                    )
                ).one()
                attempted = True
                await session.execute(
                    text(
                        "SELECT public.public_runtime_bundle_v1_append("
                        ":bundle_id,:bundle_sha256,:proof_envelope_sha256,:bundle_raw)"
                    ),
                    {
                        "bundle_id": bundle_id,
                        "bundle_sha256": expected_sha256,
                        "proof_envelope_sha256": proof_envelope_sha256,
                        "bundle_raw": bundle_raw,
                    },
                )
            readback = await self._read(
                bundle_id=bundle_id,
                expected_sha256=expected_sha256,
                proof_envelope_sha256=proof_envelope_sha256,
            )
            if readback.bundle_raw != bundle_raw:
                raise RuntimeBundleCustodyError("runtime_bundle_readback_mismatch")
            if (
                type(append_identity.backend_pid) is not int
                or type(readback.readback_backend_pid) is not int
                or type(append_identity.transaction_id) is not str
                or not append_identity.transaction_id.isascii()
                or not append_identity.transaction_id.isdigit()
                or type(readback.readback_transaction_id) is not str
                or not readback.readback_transaction_id.isascii()
                or not readback.readback_transaction_id.isdigit()
                or append_identity.transaction_id == readback.readback_transaction_id
            ):
                raise RuntimeBundleCustodyError("runtime_bundle_readback_mismatch")
            readback = replace(
                readback,
                append_backend_pid=append_identity.backend_pid,
                append_transaction_id=append_identity.transaction_id,
            )
            self._require_deployment()
            receipt = OwnedRuntimeBundleCustodyReceipt(_ISSUER)
            _RECEIPTS[receipt] = (readback, _owner(), time.monotonic_ns())
            return receipt
        except BaseException as error:
            if attempted:
                self._poisoned = True
            if isinstance(
                error, (asyncio.CancelledError, KeyboardInterrupt, SystemExit)
            ):
                raise
            if isinstance(error, RuntimeBundleCustodyError):
                raise
            raise RuntimeBundleCustodyError(
                "runtime_bundle_commit_uncertain"
                if attempted
                else "runtime_bundle_custody_unavailable"
            ) from None

    async def read_retained_bundle(
        self, *, bundle_id, expected_sha256, proof_envelope_sha256
    ):
        """Read-only reconciliation; it cannot recreate a consumed runtime receipt."""
        if (
            type(bundle_id) is not str
            or _ID.fullmatch(bundle_id) is None
            or type(expected_sha256) is not str
            or _SHA.fullmatch(expected_sha256) is None
            or type(proof_envelope_sha256) is not str
            or _SHA.fullmatch(proof_envelope_sha256) is None
        ):
            raise RuntimeBundleCustodyError("runtime_bundle_input_invalid")
        try:
            return await self._read(
                bundle_id=bundle_id,
                expected_sha256=expected_sha256,
                proof_envelope_sha256=proof_envelope_sha256,
            )
        except RuntimeBundleCustodyError:
            raise
        except Exception:  # noqa: BLE001 - Redact native connection/catalog details.
            raise RuntimeBundleCustodyError(
                "runtime_bundle_custody_unavailable"
            ) from None

    async def read_retained_bundle_by_pins(
        self, *, expected_sha256, proof_envelope_sha256
    ) -> RetainedRuntimeBundleReadback:
        """Reconcile known pins in a new owner; no append or runtime receipt.

        A poisoned owner stays poisoned. A new owner must complete the same
        restricted-role deployment preflight before this exact native readback.
        """
        bundle_id = runtime_bundle_id_v1(
            bundle_sha256=expected_sha256,
            proof_envelope_sha256=proof_envelope_sha256,
        )
        return await self.read_retained_bundle(
            bundle_id=bundle_id,
            expected_sha256=expected_sha256,
            proof_envelope_sha256=proof_envelope_sha256,
        )


__all__ = (
    "OwnedRuntimeBundleCustodyReceipt",
    "RetainedRuntimeBundleReadback",
    "RuntimeBundleCustodyError",
    "RuntimeBundleCustodyRepository",
    "runtime_bundle_id_v1",
)
