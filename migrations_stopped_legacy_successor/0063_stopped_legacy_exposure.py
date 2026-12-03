"""Expose only six legacy exposure flags to the stopped Demo writer."""

from hashlib import sha256
from importlib import import_module
from pathlib import Path

from alembic import op
from sqlalchemy import text

from app.domain import native_stopped_legacy_exposure_0063_v1 as legacy

revision = "0063"
down_revision = "0062"
branch_labels = None
depends_on = None

_PREVIOUS = import_module(
    "migrations_operational_successor.0062_stopped_operational_transition"
)
_DOMAIN_SHA256 = "3c0db72611f6ca5590c11801c1e14afe9a42eb391adc7ae04ecd4366b406c9c1"
_OWNED_TABLES = text("""
SELECT count(*) = 6 AND bool_and(
   c.relowner::bigint = :owner AND c.relkind = 'r'
   AND NOT (c.relrowsecurity OR c.relforcerowsecurity)
   AND NOT pg_catalog.has_table_privilege(CAST(:writer AS oid), c.oid, 'SELECT')
   AND NOT pg_catalog.has_any_column_privilege(CAST(:writer AS oid), c.oid, 'SELECT')
)
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname::text = ANY(CAST(:tables AS text[]))
""")
_ROLE_NAME = text("SELECT rolname FROM pg_catalog.pg_roles WHERE oid::bigint=:writer")


def _check_source():
    expected = (
        Path(__file__).resolve().parents[1]
        / "app/domain/native_stopped_legacy_exposure_0063_v1.py"
    )
    actual = Path(legacy.__file__)
    if (
        actual != expected
        or actual.is_symlink()
        or actual.is_junction()
        or sha256(actual.read_bytes()).hexdigest() != _DOMAIN_SHA256
    ):
        raise ValueError("stopped_legacy63_source_changed") from None


def _transition(*, installing):
    _check_source()
    _PREVIOUS._transition(down_revision if installing else revision)
    connection = op.get_bind()
    _, owner, _ = connection.execute(_PREVIOUS._PREVIOUS._HEAD_OWNER).one()
    writer, _, _ = _PREVIOUS._PREVIOUS._catalog(connection, owner, cold_installed=True)
    if (
        type(writer) is not int
        or connection.scalar(
            _OWNED_TABLES,
            {"owner": owner, "writer": writer, "tables": list(legacy.TABLES)},
        )
        is not True
    ):
        raise ValueError("stopped_legacy63_legacy_acl_refused") from None
    actual = connection.scalar(text(legacy.CATALOG_SQL))
    if installing:
        if actual != []:
            raise ValueError("stopped_legacy63_existing_definition") from None
        name = connection.scalar(_ROLE_NAME, {"writer": writer})
        if type(name) is not str or not name:
            raise ValueError("stopped_legacy63_writer_missing") from None
        writer_identifier = connection.dialect.identifier_preparer.quote_identifier(
            name
        )
        op.execute(legacy.CREATE_SQL)
        op.execute(f"REVOKE ALL ON FUNCTION {legacy.SIGNATURE} FROM PUBLIC")
        op.execute(
            f"GRANT EXECUTE ON FUNCTION {legacy.SIGNATURE} TO {writer_identifier}"
        )
        legacy.observe_catalog(
            connection.scalar(text(legacy.CATALOG_SQL)), owner=owner, writer=writer
        )
    else:
        legacy.observe_catalog(actual, owner=owner, writer=writer)
        op.execute(f"DROP FUNCTION {legacy.SIGNATURE} RESTRICT")
        if connection.scalar(text(legacy.CATALOG_SQL)) != []:
            raise ValueError("stopped_legacy63_definition_retained") from None


def upgrade():
    _transition(installing=True)


def downgrade():
    _transition(installing=False)
