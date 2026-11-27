"""Install the explicit DB0060 retrospective OCO reporting policy.

Revision ID: 0060
Revises: 0059

This migration changes only the report predicate and its dispatcher. It
preserves prior data and grants no runtime privilege or execution authority.
"""

from importlib import import_module

from alembic import op
from sqlalchemy import text

from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_catalog_0058_v1 as protective
from app.domain import native_protective_hold_schema_v58 as hold
from app.domain import native_protective_report_catalog_v58 as reporting_catalog
from app.domain import native_protective_report_schema_v58 as previous_report
from app.domain import native_retrospective_oco_schema_v59 as retrospective
from app.domain import native_retrospective_report_schema_v60 as reporting
from app.domain import native_submission_binding_schema_v58 as submission

revision = "0060"
down_revision = "0059"
branch_labels = None
depends_on = None

_PREVIOUS = import_module("migrations.versions.0058_protected_hold_and_live_intent")
_LOCK = """
LOCK TABLE public.alembic_version, public.demo_account_controls,
  public.qualification_account_scopes,
  public.qualification_reservations, public.qualification_reservation_transitions,
  public.qualification_submission_outcomes, public.qualification_report_spool,
  public.qualification_report_projection_receipts, public.native_live_controls_v1,
  public.native_live_reservations_v1 IN ACCESS EXCLUSIVE MODE NOWAIT
"""
_DISPATCHER = "qualification_native_report_eligible_v55"
_TERMINAL_NAMES = {
    "qualification_native_protected_hold_once_v58": hold.HOLD_VERSION,
    "qualification_native_protective_flat_once_v58": hold.TERMINAL_VERSION,
    retrospective.INDEX_NAME: retrospective.TERMINAL_VERSION,
}
_HEAD_OWNER = text("""
SELECT (SELECT array_agg(version_num::text) FROM public.alembic_version),
       relation.relowner::bigint,
       pg_catalog.current_setting('role')='none'
       AND current_user=session_user
       AND relation.relowner=(SELECT oid FROM pg_catalog.pg_roles
                              WHERE rolname=current_user)
FROM pg_catalog.pg_class relation
WHERE relation.oid='public.qualification_submission_outcomes'::regclass
""")
_STOPPED_INVENTORY = text("""
SELECT NOT EXISTS (
    SELECT 1 FROM public.demo_account_controls AS control
    WHERE control.emergency_stop IS DISTINCT FROM TRUE
       OR control.arm_request_id IS NOT NULL
       OR control.arm_expires_at IS NOT NULL
) AND NOT EXISTS (
    SELECT 1 FROM public.qualification_reservations AS reservation
    WHERE reservation.environment IS DISTINCT FROM 'demo'
       OR reservation.state IS DISTINCT FROM 'reconciled_flat'
       OR NOT EXISTS (
           SELECT 1 FROM public.demo_account_controls AS control
           WHERE control.environment=reservation.environment
             AND control.account_id=reservation.account_id
       )
) AND NOT EXISTS (
    SELECT 1 FROM public.native_live_controls_v1 AS control
    WHERE control.armed IS DISTINCT FROM FALSE
       OR control.emergency_stop IS DISTINCT FROM TRUE
       OR control.arm_id IS NOT NULL
       OR control.arm_expires_at IS NOT NULL
       OR control.lease_until > pg_catalog.clock_timestamp()
) AND NOT EXISTS (
    SELECT 1 FROM public.native_live_reservations_v1 AS reservation
    WHERE reservation.state IS DISTINCT FROM 'reconciled'
       OR NOT EXISTS (
           SELECT 1 FROM public.native_live_controls_v1 AS control
           WHERE control.environment=reservation.environment
             AND control.account_uid=reservation.account_uid
       )
)
""")
_PREDICATE = text(
    protective.FUNCTION_SQL.replace(f"'{hold.FUNCTION}'", f"'{reporting.FUNCTION}'")
)
_REPORT_HISTORY = text("""
SELECT EXISTS(
    SELECT 1 FROM public.qualification_submission_outcomes
    WHERE capture_json::jsonb->>'version' IN (:forensics, :ready)
) OR EXISTS(
    SELECT 1 FROM public.qualification_report_spool
    WHERE policy_sha256=:policy_sha
       OR public.qualification_native_plain_v55(policy_json)->>'version'=:policy_version
) OR EXISTS(
    SELECT 1 FROM public.qualification_report_projection_receipts
    WHERE policy_sha256=:policy_sha
)
""")


def _need(condition, code="retrospective60_catalog_changed"):
    if condition is not True:
        raise ValueError(code) from None


def _retrospective_snapshot(connection, *, head, owner):
    """Measure the preceding guard, both predicates and the fixed journal indexes."""
    _PREVIOUS._require_guard(retrospective.CURRENT_BODY_SHA256)
    _PREVIOUS._require_submission_guard(submission.CURRENT_BODY_SHA256)
    value = connection.scalar(text(protective.catalog_sql(profiles.DB0059)))
    _need(value["head"] == [head])
    rows = value["functions"]["functions"]
    by_name = {row["name"]: row for row in rows}
    _need(len(rows) == 2 and set(by_name) == {hold.FUNCTION, retrospective.FUNCTION})
    owner_right = [owner, owner, "EXECUTE", False]
    protective._observe_predicate(
        by_name[hold.FUNCTION],
        owner=owner,
        spec=hold,
        acl=[[0, owner, "EXECUTE", False], owner_right],
    )
    previous = by_name[retrospective.FUNCTION]
    grants = [row for row in previous["acl"] if row[0] != owner]
    writer = None
    if grants:
        _need(len(grants) == 1)
        writer = grants[0][0]
        _need(type(writer) is int and 0 < writer < 2**32 and writer != owner)
        _need(
            connection.scalar(
                text("""
SELECT rolcanlogin AND NOT (
    rolsuper OR rolbypassrls OR rolcreaterole OR rolcreatedb OR rolreplication
)
FROM pg_catalog.pg_roles WHERE oid::bigint=:writer
"""),
                {"writer": writer},
            )
            is True
        )
    protective._observe_predicate(
        previous,
        owner=owner,
        spec=retrospective,
        acl=sorted(
            [owner_right]
            if writer is None
            else [owner_right, [writer, owner, "EXECUTE", False]]
        ),
    )
    indexes = value["indexes"]
    _need(len(indexes["tables"]) == 1)
    table = indexes["tables"][0]["oid"]
    index_rows = indexes["indexes"]
    _need(
        len(index_rows) == len(_TERMINAL_NAMES)
        and {row["name"] for row in index_rows} == set(_TERMINAL_NAMES)
    )
    for row in index_rows:
        name = row["name"]
        protective._index(
            row, owner=owner, table_oid=table, name=name, version=_TERMINAL_NAMES[name]
        )
    return writer, value


def _report_snapshot(connection, *, owner, writer, current):
    """Verify the dispatcher body and capture all inherited report definitions."""
    _PREVIOUS._require_report_guard(current.ELIGIBLE_SQL)
    value = connection.scalar(text(reporting_catalog.CATALOG_SQL))
    if current is previous_report:
        reporting_catalog.observe_catalog(
            value,
            owner=owner,
            actor=owner if writer is None else writer,
            owner_mode=writer is None,
        )
    rows = value["functions"]["functions"]
    _need(len([row for row in rows if row["name"] == _DISPATCHER]) == 1)
    return (
        value["tables"],
        [
            {
                key: item
                for key, item in row.items()
                if key not in {"source", "definition"}
            }
            if row["name"] == _DISPATCHER
            else row
            for row in rows
        ],
    )


def _predicate(connection, *, owner, installed):
    rows = connection.scalar(_PREDICATE)["functions"]
    if not installed:
        _need(rows == [])
        return
    _need(len(rows) == 1)
    protective._observe_predicate(
        rows[0], owner=owner, spec=reporting, acl=[[owner, owner, "EXECUTE", False]]
    )


def _require_no_report_history(connection):
    _need(
        connection.scalar(
            _REPORT_HISTORY,
            {
                "forensics": reporting.FORENSICS_VERSION,
                "ready": reporting.READY_VERSION,
                "policy_sha": reporting.REPORT_POLICY_SHA256,
                "policy_version": reporting.REPORT_POLICY_VERSION,
            },
        )
        is False,
        "retrospective60_preserve_report_history",
    )


def _transition(*, head, before, after, statements, installing):
    op.execute(_LOCK)
    connection = op.get_bind()
    actual, owner, direct_owner = connection.execute(_HEAD_OWNER).one()
    _need(
        actual == [head] and type(owner) is int and owner > 0 and direct_owner is True
    )
    _need(
        connection.scalar(_STOPPED_INVENTORY) is True,
        "retrospective60_local_stop_required",
    )
    writer, ancestry = _retrospective_snapshot(connection, head=head, owner=owner)
    inherited = _report_snapshot(connection, owner=owner, writer=writer, current=before)
    _predicate(connection, owner=owner, installed=not installing)
    _require_no_report_history(connection)
    for sql in statements:
        op.execute(sql)
    _predicate(connection, owner=owner, installed=installing)
    _need(
        _retrospective_snapshot(connection, head=head, owner=owner)
        == (writer, ancestry)
    )
    _need(
        _report_snapshot(connection, owner=owner, writer=writer, current=after)
        == inherited
    )
    _require_no_report_history(connection)


def upgrade():
    _transition(
        head=down_revision,
        before=previous_report,
        after=reporting,
        statements=reporting.statements(),
        installing=True,
    )


def downgrade():
    _transition(
        head=revision,
        before=reporting,
        after=previous_report,
        statements=reporting.restore_statements(),
        installing=False,
    )
