"""Install the explicit DB0061 stopped leverage recovery guard.

Revision ID: 0061
Revises: 0060

This migration changes one retained trigger function. Ordinary DB0058
rollouts and the authority of the existing Demo and Live profiles are separate.
"""

from dataclasses import dataclass
from hashlib import sha256
from importlib import import_module
from pathlib import Path

from alembic import op
from sqlalchemy import text

from app.domain import native_leverage_configuration_catalog_v55 as catalog
from app.domain import native_leverage_configuration_cold_catalog_v61 as cold_catalog
from app.domain import native_leverage_configuration_cold_schema_v61 as cold
from app.domain import native_leverage_configuration_schema_v55 as original
from app.domain.source_primitives import canonical

revision = "0061"
down_revision = "0060"
branch_labels = None
depends_on = None

_PREVIOUS = import_module(
    "migrations_report_successor.0060_retrospective_oco_reporting"
)
_COLD_SCHEMA_SOURCE_SHA256 = (
    "89a7c96efdd05fffe91982603efe394e74cdb890babf9fd57707f64e4794246b"
)
_LOCK = """
LOCK TABLE public.alembic_version, public.demo_account_controls,
  public.demo_control_journal, public.qualification_account_scopes,
  public.qualification_reservations, public.native_live_controls_v1,
  public.native_live_reservations_v1,
  public.qualification_leverage_configuration_intents_v1,
  public.qualification_leverage_configuration_attempts_v1,
  public.qualification_leverage_configuration_results_v1
IN ACCESS EXCLUSIVE MODE NOWAIT
"""
_GUARD = "qualification_leverage_configuration_guard_v55"
_HEAD_OWNER = text("""
SELECT (SELECT array_agg(version_num::text) FROM public.alembic_version),
       relation.relowner::bigint,
       CURRENT_USER=SESSION_USER
       AND pg_catalog.current_setting('role')='none'
       AND pg_catalog.current_setting('session_replication_role')='origin'
       AND relation.relowner=(
          SELECT oid FROM pg_catalog.pg_roles WHERE rolname=CURRENT_USER
       )
FROM pg_catalog.pg_class relation
WHERE relation.oid='public.qualification_leverage_configuration_intents_v1'::regclass
""")
_RESTRICTED_WRITER = text("""
SELECT r.rolcanlogin
       AND NOT (r.rolsuper OR r.rolbypassrls OR r.rolcreaterole
                OR r.rolcreatedb OR r.rolreplication)
       AND NOT EXISTS (
           SELECT 1 FROM pg_catalog.pg_auth_members membership
           WHERE membership.member=r.oid OR membership.roleid=r.oid
       )
FROM pg_catalog.pg_roles r WHERE r.oid::bigint=:writer
""")
_PREPARED = text("""
WITH active AS (
    SELECT i.*,
           c.emergency_stop IS TRUE
           AND c.arm_request_id IS NULL
           AND c.arm_expires_at IS NULL
           AND c.lease_until < pg_catalog.clock_timestamp()
           AND c.control_revision > i.control_revision
           AND c.control_revision - i.control_revision <= :max_revisions
           AND c.owner_sha256 = i.core_json::jsonb->>'owner_sha256'
           AND to_jsonb(c.owner_epoch) = i.core_json::jsonb->'owner_epoch'
           AND j.state_sha256 = c.state_sha256
           AND older.event_sha256 = i.control_event_sha256
           AND i.phase = 'prepared'
           AND i.environment = 'demo' AND i.settlement_currency = 'USDT'
           AND s.account_revision = i.account_revision
           AND s.ledger_revision = i.ledger_revision
           AND s.claims_sha256 IS NOT DISTINCT FROM i.claims_sha256
           AND i.db_recorded_at < i.original_expires_at
           AND i.original_expires_at < pg_catalog.clock_timestamp()
           AND i.latest_result_sequence = 0
           AND i.db_role_oid::bigint = :writer
           AND i.plan_json::jsonb->>'action' = 'SET_LEVERAGE'
           AND i.plan_json::jsonb->'configured_leverage'
               IS DISTINCT FROM i.plan_json::jsonb->'target_leverage'
           AND (SELECT count(*) FROM public.demo_control_journal h
                WHERE h.environment=i.environment AND h.account_id=i.account_id
                  AND h.control_revision BETWEEN i.control_revision AND c.control_revision)
               = c.control_revision-i.control_revision+1
           AND EXISTS (
               SELECT 1 FROM public.demo_control_journal h
               WHERE h.environment=i.environment AND h.account_id=i.account_id
                 AND h.control_revision>i.control_revision
                 AND h.control_revision<=c.control_revision AND h.action='estop'
           )
           AND NOT EXISTS (
               SELECT 1 FROM (
                   SELECT h.control_revision, h.action, h.previous_sha256,
                          lag(h.event_sha256) OVER (ORDER BY h.control_revision) AS prior_event
                   FROM public.demo_control_journal h
                   WHERE h.environment=i.environment AND h.account_id=i.account_id
                     AND h.control_revision BETWEEN i.control_revision AND c.control_revision
               ) AS chain
               WHERE chain.control_revision>i.control_revision
                 AND (chain.action NOT IN ('estop','disarm')
                      OR chain.previous_sha256 IS DISTINCT FROM chain.prior_event)
           )
           AND NOT EXISTS (
               SELECT 1
               FROM public.qualification_leverage_configuration_attempts_v1 a
               WHERE a.intent_id=i.intent_id
           )
           AND NOT EXISTS (
               SELECT 1
               FROM public.qualification_leverage_configuration_results_v1 r
               WHERE r.intent_id=i.intent_id
           ) AS recovery_eligible
    FROM public.qualification_leverage_configuration_intents_v1 i
    LEFT JOIN public.demo_account_controls c USING (environment, account_id)
    LEFT JOIN public.qualification_account_scopes s
      ON (s.environment,s.account_id,s.settlement_currency)
         = (i.environment,i.account_id,i.settlement_currency)
    LEFT JOIN public.demo_control_journal j
      ON (j.environment,j.account_id,j.control_revision)
         = (c.environment,c.account_id,c.control_revision)
    LEFT JOIN public.demo_control_journal older
      ON (older.environment,older.account_id,older.control_revision)
         = (i.environment,i.account_id,i.control_revision)
    WHERE i.phase IN ('prepared','attempted','verified','unknown')
)
SELECT count(*), count(*) FILTER (WHERE recovery_eligible IS NOT TRUE),
       pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
           COALESCE(string_agg(pg_catalog.encode(pg_catalog.sha256(
               pg_catalog.convert_to((to_jsonb(active)-'recovery_eligible')::text,'UTF8')
           ),'hex'), '' ORDER BY intent_id),''),'UTF8'
       )),'hex')
FROM active
""")
_LEGACY_RESULTS_ONLY = text("""
SELECT NOT EXISTS (
    SELECT 1 FROM public.qualification_leverage_configuration_results_v1
    WHERE result_json::jsonb->>'schema_version'
        IS DISTINCT FROM 'ctcc.native_leverage_configuration.result.v1'
       OR result_json::jsonb ? 'cold_recovery_schema'
)
""")


@dataclass(frozen=True, slots=True)
class ConfigurationInstallProofV1:
    database_head: str
    owner_oid: int
    writer_oid: int | None
    unchanged_catalog_sha256: str
    guard_sha256: str
    retained_prepared_count: int
    retained_prepared_sha256: str


def _need(condition, code="configuration61_catalog_changed"):
    if condition is not True:
        raise ValueError(code) from None


def _require_schema_module():
    expected = (
        Path(__file__).resolve().parents[1]
        / "app/domain/native_leverage_configuration_cold_schema_v61.py"
    )
    source = Path(cold.__file__)
    _need(
        source == expected
        and not source.is_symlink()
        and not source.is_junction()
        and sha256(source.read_bytes()).hexdigest() == _COLD_SCHEMA_SOURCE_SHA256,
        "configuration61_schema_source_changed",
    )


def _writer(connection, value, owner):
    writers = {
        acl[0] for table in value["tables"] for acl in table["acl"] if acl[0] != owner
    }
    _need(len(writers) <= 1)
    if not writers:
        return None
    writer = next(iter(writers))
    _need(
        type(writer) is int
        and 0 < writer < 2**32
        and connection.scalar(_RESTRICTED_WRITER, {"writer": writer}) is True
    )
    return writer


def _catalog(connection, owner, *, cold_installed):
    value = connection.scalar(text(catalog.CATALOG_SQL))
    _need(type(value) is dict)
    writer = _writer(connection, value, owner)
    functions = value["functions"]["functions"]
    guards = [row for row in functions if row["name"] == _GUARD]
    _need(len(guards) == 1)
    guard = guards[0]
    expected_sql = cold.GUARD_SQL_V61 if cold_installed else original.GUARD_SQL
    source_sha256 = (
        cold.GUARD_SHA256_V61 if cold_installed else cold.ORIGINAL_GUARD_SHA256
    )
    _need(sha256(expected_sql.encode("ascii")).hexdigest() == source_sha256)
    expected_body = expected_sql.split("$f$")[1]
    body_sha256 = (
        cold.GUARD_BODY_SHA256_V61
        if cold_installed
        else cold.ORIGINAL_GUARD_BODY_SHA256
    )
    _need(
        type(guard["source"]) is str
        and guard["source"] == expected_body
        and sha256(guard["source"].encode("utf-8")).hexdigest() == body_sha256
    )
    observer = cold_catalog if cold_installed else catalog
    observer.observe_catalog(
        value,
        owner=owner,
        actor=owner if writer is None else writer,
        owner_mode=writer is None,
    )
    unchanged = {
        **value,
        "functions": {
            **value["functions"],
            "functions": [
                {
                    key: item
                    for key, item in row.items()
                    if key not in ("source", "definition")
                }
                if row is guard
                else row
                for row in functions
            ],
        },
    }
    return writer, sha256(canonical(unchanged)).hexdigest(), body_sha256


def prove_configuration_install_v1(connection, *, database_head, cold_installed):
    """Measure the exact stopped install stage without changing DB state."""
    _require_schema_module()
    _need(
        type(database_head) is str
        and database_head in (down_revision, revision)
        and type(cold_installed) is bool
    )
    actual, owner, direct_owner = connection.execute(_HEAD_OWNER).one()
    _need(
        actual == [database_head]
        and type(owner) is int
        and 0 < owner < 2**32
        and direct_owner is True,
        "configuration61_head_or_owner_refused",
    )
    _need(
        connection.scalar(_PREVIOUS._STOPPED_INVENTORY) is True,
        "configuration61_local_stop_required",
    )
    writer, unchanged, guard = _catalog(
        connection, owner, cold_installed=cold_installed
    )
    count, blocked, digest = connection.execute(
        _PREPARED, {"writer": writer, "max_revisions": cold.MAX_CONTROL_REVISIONS}
    ).one()
    _need(
        type(count) is int
        and count >= 0
        and type(blocked) is int
        and blocked == 0
        and type(digest) is str
        and len(digest) == 64
        and all(char in "0123456789abcdef" for char in digest),
        "configuration61_unresolved_or_changed_intent",
    )
    return ConfigurationInstallProofV1(
        database_head, owner, writer, unchanged, guard, count, digest
    )


def _transition(*, installing):
    _need(op.get_context().as_sql is False, "configuration61_online_owner_required")
    op.execute(_LOCK)
    connection = op.get_bind()
    database_head = down_revision if installing else revision
    before = prove_configuration_install_v1(
        connection, database_head=database_head, cold_installed=not installing
    )
    if not installing:
        _need(
            connection.scalar(_LEGACY_RESULTS_ONLY) is True,
            "configuration61_preserve_cold_recovery_history",
        )
    statements = (
        cold.upgrade_statements() if installing else cold.downgrade_statements()
    )
    for statement in statements:
        op.execute(statement)
    after = prove_configuration_install_v1(
        connection, database_head=database_head, cold_installed=installing
    )
    _need(
        after.owner_oid == before.owner_oid
        and after.writer_oid == before.writer_oid
        and after.unchanged_catalog_sha256 == before.unchanged_catalog_sha256
        and after.retained_prepared_count == before.retained_prepared_count
        and after.retained_prepared_sha256 == before.retained_prepared_sha256
    )


def upgrade():
    _transition(installing=True)


def downgrade():
    _transition(installing=False)
