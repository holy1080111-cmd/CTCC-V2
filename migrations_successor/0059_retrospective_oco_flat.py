"""Add a narrowly scoped retrospective Demo OCO flat transition.

Revision ID: 0059
Revises: 0058

This explicit successor leaves positions, controls and all existing evidence
unchanged. Installation neither grants execution nor arms an account.
"""

from importlib import import_module

from alembic import op

from app.domain import native_protective_hold_schema_v58 as protective
from app.domain import native_retrospective_oco_schema_v59 as retrospective
from app.domain import native_submission_binding_schema_v58 as submission

revision = "0059"
down_revision = "0058"
branch_labels = None
depends_on = None

_previous = import_module("migrations.versions.0058_protected_hold_and_live_intent")
_LOCK = (
    "LOCK TABLE public.qualification_account_scopes, "
    "public.qualification_reservations, public.qualification_reservation_transitions, "
    "public.qualification_submission_outcomes IN ACCESS EXCLUSIVE MODE NOWAIT"
)


def _require_ungranted_predicate():
    op.execute(f"""
DO $check$ BEGIN
 IF NOT EXISTS (
  SELECT 1 FROM pg_catalog.pg_proc p
  JOIN pg_catalog.pg_class c
   ON c.oid='public.qualification_reservations'::regclass
  JOIN pg_catalog.pg_language l ON l.oid=p.prolang
  WHERE p.oid=pg_catalog.to_regprocedure(
      'public.{retrospective.FUNCTION}({retrospective.FUNCTION_IDENTITY})')
   AND p.proowner=c.relowner AND l.lanname='plpgsql'
   AND p.prorettype='pg_catalog.bool'::regtype AND p.pronargs=2
   AND NOT p.proretset AND NOT p.prosecdef AND NOT p.proisstrict
   AND NOT p.proleakproof AND p.prokind='f' AND p.provolatile='v'
   AND p.proparallel='u' AND p.prosupport=0
   AND p.pronargdefaults=0 AND p.provariadic=0
   AND p.proconfig=ARRAY['search_path=pg_catalog, pg_temp']::text[]
   AND pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p.prosrc,'UTF8')),'hex')
       ='{retrospective.PREDICATE_BODY_SHA256}'
   AND ARRAY(SELECT a.privilege_type FROM pg_catalog.aclexplode(
       COALESCE(p.proacl,pg_catalog.acldefault('f',p.proowner))) a
       WHERE a.grantee=p.proowner AND a.grantor=p.proowner)=ARRAY['EXECUTE']::text[]
   AND NOT EXISTS(SELECT 1 FROM pg_catalog.aclexplode(
       COALESCE(p.proacl,pg_catalog.acldefault('f',p.proowner))) a
       WHERE a.grantee<>p.proowner OR a.grantor<>p.proowner)
 ) THEN RAISE EXCEPTION 'retrospective59_predicate_or_acl_changed'; END IF;
END $check$;
""")


def upgrade():
    op.execute(_LOCK)
    _previous._require_guard(protective.CURRENT_BODY_SHA256)
    _previous._require_submission_guard(submission.CURRENT_BODY_SHA256)
    for statement in retrospective.statements():
        op.execute(statement)
    _require_ungranted_predicate()
    op.execute(retrospective.CURRENT_SQL)
    _previous._require_guard(retrospective.CURRENT_BODY_SHA256)


def downgrade():
    op.execute(_LOCK)
    _previous._require_guard(retrospective.CURRENT_BODY_SHA256)
    _previous._require_submission_guard(submission.CURRENT_BODY_SHA256)
    _require_ungranted_predicate()
    op.execute(f"""
DO $check$ BEGIN
 IF EXISTS(SELECT 1 FROM public.qualification_submission_outcomes
      WHERE capture_json::jsonb->>'version'='{retrospective.TERMINAL_VERSION}')
 OR EXISTS(SELECT 1 FROM public.qualification_reservation_transitions
      WHERE reason_code='{retrospective.TRANSITION_REASON}')
 THEN RAISE EXCEPTION 'retrospective59_preserve_terminal_history'; END IF;
END $check$;
""")
    op.execute(protective.CURRENT_SQL)
    for statement in retrospective.restore_statements():
        op.execute(statement)
    _previous._require_guard(protective.CURRENT_BODY_SHA256)
