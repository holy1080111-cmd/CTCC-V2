"""Record a stopped, locally reconciled boundary after DB0061 recovery.

Only Alembic's revision row changes. The retained schema, Stop latches,
account journal, risk and leverage ledgers are preserved.
"""

from datetime import UTC
from importlib import import_module

from alembic import op
from sqlalchemy import text

from app.domain import native_close_intent_catalog_v55 as original_close
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_catalog_0058_v1 as protective
from app.domain import native_protective_report_catalog_v58 as reporting
from scripts import native_owner_upgrade_0057_v1 as stopped
from scripts import native_owner_upgrade_0059_v1 as recovery

revision = "0062"
down_revision = "0061"
branch_labels = None
depends_on = None

_PREVIOUS = import_module(
    "migrations_configuration_successor.0061_cold_leverage_configuration"
)
_LOCK_VERSION = "LOCK TABLE public.alembic_version IN ACCESS EXCLUSIVE MODE NOWAIT"
_LOCK_INVENTORY = """
LOCK TABLE public.demo_account_controls, public.demo_control_journal,
 public.demo_automation_state, public.demo_soak_sessions,
 public.qualification_account_scopes, public.qualification_reservations,
 public.qualification_reservation_transitions, public.qualification_submission_outcomes,
 public.qualification_report_spool, public.qualification_report_projection_receipts,
 public.qualification_leverage_configuration_intents_v1,
 public.qualification_leverage_configuration_attempts_v1,
 public.qualification_leverage_configuration_results_v1,
 public.okx_demo_position_state, public.okx_demo_order_state,
 public.okx_demo_algo_order_state, public.positions, public.orders,
 public.protective_orders, public.trades, public.native_live_controls_v1,
 public.native_live_reservations_v1 IN SHARE ROW EXCLUSIVE MODE NOWAIT
"""
_JOURNAL_HEADS = text("""
SELECT NOT EXISTS (
 SELECT 1 FROM public.demo_account_controls AS c
 LEFT JOIN public.demo_control_journal AS j
   ON (j.environment, j.account_id, j.control_revision)
    = (c.environment, c.account_id, c.control_revision)
 WHERE j.state_sha256 IS DISTINCT FROM c.state_sha256
    OR pg_catalog.encode(pg_catalog.sha256(
         pg_catalog.convert_to(j.event_json,'UTF8')), 'hex')
       IS DISTINCT FROM j.event_sha256
    OR j.event_json::jsonb->'state' IS DISTINCT FROM c.state_json::jsonb
    OR EXISTS (
       SELECT FROM public.demo_control_journal AS later
       WHERE (later.environment,later.account_id)=(c.environment,c.account_id)
         AND later.control_revision>c.control_revision
    )
)
""")


def _prove_local_stop(connection):
    now = connection.scalar(text("SELECT pg_catalog.clock_timestamp()"))
    controls = [
        {
            **dict(row),
            **{
                name: row[name].astimezone(UTC).isoformat()
                for name in ("lease_until", "created_at", "updated_at")
            },
        }
        for row in connection.execute(recovery._STOPPED_CONTROLS).mappings()
    ]
    shared = connection.scalar(
        text(
            "SELECT jsonb_agg(to_jsonb(s) ORDER BY id) "
            "FROM (SELECT * FROM public.demo_automation_state ORDER BY id LIMIT 2) AS s"
        )
    )
    counts = {
        name: connection.scalar(text(sql)) for name, sql in stopped._COUNTS.items()
    }
    try:
        stopped._validate_local(
            {
                "now": now.astimezone(UTC).isoformat(),
                "controls": controls,
                "automation": shared,
                "counts": counts,
            }
        )
    except (TypeError, ValueError, KeyError, AttributeError):
        raise ValueError("operational62_local_state_unresolved") from None
    if (
        connection.scalar(_PREVIOUS._PREVIOUS._STOPPED_INVENTORY) is not True
        or connection.scalar(_JOURNAL_HEADS) is not True
    ):
        raise ValueError("operational62_local_state_unresolved") from None


def _transition(expected):
    if op.get_context().as_sql is not False:
        raise ValueError("operational62_online_owner_required") from None
    op.execute(_LOCK_VERSION)
    op.execute(_LOCK_INVENTORY)
    connection = op.get_bind()
    heads, owner, direct_owner = connection.execute(_PREVIOUS._HEAD_OWNER).one()
    if heads != [expected] or type(owner) is not int or direct_owner is not True:
        raise ValueError("operational62_head_or_owner_refused") from None
    _prove_local_stop(connection)
    _PREVIOUS._require_schema_module()
    writer, _, _ = _PREVIOUS._catalog(connection, owner, cold_installed=True)
    if writer is None:
        raise ValueError("operational62_installed_writer_required") from None
    profile = profiles.from_head(expected)
    protective.observe_catalog(
        connection.scalar(text(protective.catalog_sql(profile))),
        owner=owner,
        original_close=connection.scalar(text(original_close.CATALOG_SQL)),
        profile=profile,
        writer=writer,
    )
    reporting.observe_catalog(
        connection.scalar(text(reporting.catalog_sql(profile))),
        owner=owner,
        actor=writer,
        owner_mode=False,
        profile=profile,
        writer=writer,
    )


def upgrade():
    _transition(down_revision)


def downgrade():
    _transition(revision)
