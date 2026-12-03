"""Additive DB0064 predicates for retained DB0060 reports on a stopped account.

The DB0060 and DB0063 functions remain byte-identical. These definitions grant
no authority until a separate owner migration installs and reads back their
exact catalog and an explicit DB0064 reader selects them.
"""

from hashlib import sha256

from app.domain import native_retrospective_report_schema_v60 as report60
from app.domain import native_stopped_legacy_exposure_0063_v1 as legacy63

REPORT_FUNCTION = "qualification_native_retrospective_report_eligible_v64"
REPORT_SIGNATURE = f"public.{REPORT_FUNCTION}(text,text,text,text)"
LEGACY_FUNCTION = "ctcc_stopped_legacy_exposure_v64"
LEGACY_SIGNATURE = f"public.{LEGACY_FUNCTION}()"


def _once(source: str, old: str, new: str) -> str:
    if source.count(old) != 1 or old == new:
        raise ValueError("retained_report64_source_changed") from None
    return source.replace(old, new, 1)


_report = report60.PREDICATE_SQL
_report = _once(
    _report,
    f"CREATE FUNCTION public.{report60.FUNCTION}(",
    f"CREATE FUNCTION public.{REPORT_FUNCTION}(",
)
_report = _once(
    _report,
    f"public.{report60.FUNCTION}(text,text,text,text)",
    REPORT_SIGNATURE,
)
REPORT_SQL = _once(_report, "ARRAY['0060']", "ARRAY['0064']")

_legacy = _once(legacy63.CREATE_SQL, legacy63.SIGNATURE, LEGACY_SIGNATURE)
LEGACY_SQL = _once(_legacy, "ARRAY['0063']", "ARRAY['0064']")


def _body(sql: str, delimiter: str) -> str:
    parts = sql.split(delimiter)
    if len(parts) != 3 or not parts[1]:
        raise ValueError("retained_report64_sql_body_changed") from None
    return parts[1]


REPORT_BODY = _body(REPORT_SQL, "$ctcc$")
LEGACY_BODY = _body(LEGACY_SQL, "$legacy$")
REPORT_BODY_SHA256 = sha256(REPORT_BODY.encode()).hexdigest()
LEGACY_BODY_SHA256 = sha256(LEGACY_BODY.encode()).hexdigest()

CATALOG_SQL = f"""
SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
  'oid',p.oid::bigint,'name',p.proname,'namespace',n.nspname,
  'owner',p.proowner::bigint,'arguments',pg_catalog.oidvectortypes(p.proargtypes),
  'returns',pg_catalog.pg_get_function_result(p.oid),'language',l.lanname,
  'security_definer',p.prosecdef,'kind',p.prokind::text,
  'volatility',p.provolatile::text,'parallel',p.proparallel::text,
  'strict',p.proisstrict,'leakproof',p.proleakproof,
  'returns_set',p.proretset,'defaults',p.pronargdefaults,
  'support_zero',p.prosupport=0,'config',p.proconfig,'source',p.prosrc,
  'acl_valid',CASE WHEN p.proacl IS NULL OR pg_catalog.cardinality(p.proacl)=0
    THEN true WHEN pg_catalog.array_ndims(p.proacl)<>1
    OR pg_catalog.array_lower(p.proacl,1)<>1 THEN false
    ELSE pg_catalog.array_position(p.proacl,NULL) IS NULL END,
  'acl',coalesce((SELECT pg_catalog.jsonb_agg(pg_catalog.jsonb_build_array(
    a.grantee::bigint,a.grantor::bigint,a.privilege_type,a.is_grantable)
    ORDER BY a.grantee,a.privilege_type)
    FROM pg_catalog.aclexplode(coalesce(p.proacl,pg_catalog.acldefault('f',p.proowner))) a),
    '[]'::jsonb)
) ORDER BY p.proname,p.oid),'[]'::jsonb)
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
JOIN pg_catalog.pg_language l ON l.oid=p.prolang
WHERE n.nspname='public' AND p.proname IN ('{REPORT_FUNCTION}','{LEGACY_FUNCTION}')
"""


def observe_catalog(value, *, owner: int, writer: int) -> tuple[tuple[str, int], ...]:
    """Require the two exact physical functions, bodies, owner and private ACLs."""
    if (
        type(owner) is not int
        or type(writer) is not int
        or not 0 < owner < 2**32
        or not 0 < writer < 2**32
        or owner == writer
        or type(value) is not list
        or len(value) != 2
    ):
        raise ValueError("retained_report64_catalog_refused") from None
    expected = {
        REPORT_FUNCTION: (
            "text, text, text, text",
            "boolean",
            "plpgsql",
            False,
            "v",
            ["search_path=pg_catalog, pg_temp"],
            REPORT_BODY,
        ),
        LEGACY_FUNCTION: (
            "",
            "jsonb",
            "sql",
            True,
            "s",
            ["search_path=pg_catalog, pg_temp", "row_security=off"],
            LEGACY_BODY,
        ),
    }
    seen: dict[str, int] = {}
    for row in value:
        if (
            type(row) is not dict
            or set(row)
            != {
                "oid",
                "name",
                "namespace",
                "owner",
                "arguments",
                "returns",
                "language",
                "security_definer",
                "kind",
                "volatility",
                "parallel",
                "strict",
                "leakproof",
                "returns_set",
                "defaults",
                "support_zero",
                "config",
                "source",
                "acl_valid",
                "acl",
            }
            or row["name"] not in expected
            or row["name"] in seen
        ):
            raise ValueError("retained_report64_catalog_refused") from None
        arguments, returns, language, definer, volatility, config, body = expected[
            row["name"]
        ]
        if (
            type(row["oid"]) is not int
            or not 0 < row["oid"] < 2**32
            or row["oid"] in seen.values()
            or row["namespace"] != "public"
            or row["owner"] != owner
            or row["arguments"] != arguments
            or row["returns"] != returns
            or row["language"] != language
            or row["security_definer"] is not definer
            or row["kind"] != "f"
            or row["volatility"] != volatility
            or row["parallel"] != "u"
            or row["strict"] is not False
            or row["leakproof"] is not False
            or row["returns_set"] is not False
            or type(row["defaults"]) is not int
            or row["defaults"] != 0
            or row["support_zero"] is not True
            or row["config"] != config
            or row["source"] != body
            or row["acl_valid"] is not True
            or row["acl"]
            != sorted(
                [[owner, owner, "EXECUTE", False], [writer, owner, "EXECUTE", False]]
            )
        ):
            raise ValueError("retained_report64_catalog_refused") from None
        seen[row["name"]] = row["oid"]
    if set(seen) != set(expected):
        raise ValueError("retained_report64_catalog_refused") from None
    return tuple(sorted(seen.items()))
