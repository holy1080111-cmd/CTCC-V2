"""Exact catalog of the restricted DB0063 legacy-exposure predicate."""

from hashlib import sha256

FUNCTION = "ctcc_stopped_legacy_exposure_v63"
SIGNATURE = f"public.{FUNCTION}()"
TABLES = (
    "native_live_controls_v1",
    "native_live_reservations_v1",
    "orders",
    "positions",
    "protective_orders",
    "trades",
)

_BODY = """
SELECT CASE WHEN SESSION_USER <> CURRENT_USER
 AND pg_catalog.current_setting('role') = 'none'
 AND pg_catalog.current_setting('session_replication_role') = 'origin'
 AND (SELECT array_agg(version_num::text) FROM public.alembic_version)
     = ARRAY['0063']::text[]
THEN pg_catalog.jsonb_build_object(
 'orders', EXISTS (
   SELECT FROM public.orders
   WHERE status IS NULL
      OR status NOT IN ('filled','canceled','cancelled','rejected','expired','mmp_canceled')
 ),
 'positions', EXISTS (
   SELECT FROM public.positions WHERE status IS DISTINCT FROM 'closed' OR closed_at IS NULL
 ),
 'protective_orders', EXISTS (
   SELECT FROM public.protective_orders
   WHERE status IS NULL
      OR status NOT IN ('filled','canceled','cancelled','rejected','expired','closed')
 ),
 'trades', EXISTS (
   SELECT FROM public.trades WHERE status IS DISTINCT FROM 'closed' OR closed_at IS NULL
 ),
 'native_live_controls_v1', EXISTS (
   SELECT FROM public.native_live_controls_v1 AS control
   WHERE control.armed IS DISTINCT FROM FALSE
      OR control.emergency_stop IS DISTINCT FROM TRUE
      OR control.arm_id IS NOT NULL OR control.arm_expires_at IS NOT NULL
      OR control.lease_until IS NULL
      OR control.lease_until > pg_catalog.statement_timestamp()
 ),
 'native_live_reservations_v1', EXISTS (
   SELECT FROM public.native_live_reservations_v1 AS reservation
   WHERE reservation.state IS DISTINCT FROM 'reconciled'
      OR NOT EXISTS (
        SELECT FROM public.native_live_controls_v1 AS control
        WHERE (control.environment, control.account_uid) =
              (reservation.environment, reservation.account_uid)
      )
 )
)
ELSE NULL END
"""
CREATE_SQL = (
    f"""CREATE FUNCTION {SIGNATURE}
RETURNS jsonb LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET row_security = off
AS $legacy$"""
    + _BODY
    + "$legacy$"
)

CATALOG_SQL = f"""
SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
  'name', p.proname,
  'owner', p.proowner::bigint,
  'language', l.lanname,
  'arguments', pg_catalog.pg_get_function_identity_arguments(p.oid),
  'result', pg_catalog.pg_get_function_result(p.oid),
  'defaults', p.pronargdefaults,
  'kind', p.prokind,
  'volatility', p.provolatile,
  'parallel', p.proparallel,
  'security_definer', p.prosecdef,
  'strict', p.proisstrict,
  'leakproof', p.proleakproof,
  'returns_set', p.proretset,
  'config', p.proconfig,
  'source', p.prosrc,
  'acl', (
    SELECT pg_catalog.jsonb_agg(
      pg_catalog.jsonb_build_array(
        a.grantee::bigint, a.grantor::bigint, a.privilege_type, a.is_grantable
      ) ORDER BY a.grantee, a.grantor, a.privilege_type
    )
    FROM pg_catalog.aclexplode(
      coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))
    ) AS a
  )
) ORDER BY p.oid), '[]'::jsonb)
FROM pg_catalog.pg_proc AS p
JOIN pg_catalog.pg_namespace AS n ON n.oid = p.pronamespace
JOIN pg_catalog.pg_language AS l ON l.oid = p.prolang
WHERE n.nspname = 'public' AND p.proname = '{FUNCTION}'
"""


def observe_catalog(value, *, owner, writer):
    """Verify the only overload, actual source, owner and exact delegated ACL."""
    if (
        type(owner) is not int
        or type(writer) is not int
        or not 0 < owner < 2**32
        or not 0 < writer < 2**32
        or owner == writer
    ):
        raise ValueError("stopped_legacy63_catalog_refused") from None
    expected = {
        "name": FUNCTION,
        "owner": owner,
        "language": "sql",
        "arguments": "",
        "result": "jsonb",
        "defaults": 0,
        "kind": "f",
        "volatility": "s",
        "parallel": "u",
        "security_definer": True,
        "strict": False,
        "leakproof": False,
        "returns_set": False,
        "config": ["search_path=pg_catalog, pg_temp", "row_security=off"],
        "source": _BODY,
        "acl": sorted(
            [[owner, owner, "EXECUTE", False], [writer, owner, "EXECUTE", False]]
        ),
    }
    if (
        type(value) is not list
        or len(value) != 1
        or type(value[0]) is not dict
        or value[0] != expected
        or type(value[0]["defaults"]) is not int
        or value[0]["security_definer"] is not True
        or any(
            value[0][name] is not False
            for name in ("strict", "leakproof", "returns_set")
        )
    ):
        raise ValueError("stopped_legacy63_catalog_refused") from None
    return sha256(CREATE_SQL.encode("ascii")).hexdigest()
