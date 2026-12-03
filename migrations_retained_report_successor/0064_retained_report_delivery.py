"""Install two restricted stopped DB0064 predicates without modifying prior data."""

from hashlib import sha256
from importlib import import_module
from pathlib import Path

from alembic import op
from sqlalchemy import text

from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_report_catalog_v58 as inherited_report
from app.domain import native_retained_report_schema_v64 as retained
from app.domain import native_stopped_legacy_exposure_0063_v1 as inherited_legacy

revision = "0064"
down_revision = "0063"
branch_labels = None
depends_on = None

_PREVIOUS = import_module(
    "migrations_stopped_legacy_successor.0063_stopped_legacy_exposure"
)
_OPERATIONAL = _PREVIOUS._PREVIOUS
_CONFIGURATION = _OPERATIONAL._PREVIOUS

_DOMAIN_SHA256 = "fd2b13ef2d792f2d1c7ba9b97ae7a6a16e653e18f49bae823f28a616ae9372a3"
_REPORT_BODY_SHA256 = "4870645c00f5808669387552282a12cda8c15e3ed3b77ba798bebc61deb11ac6"
_LEGACY_BODY_SHA256 = "72d547ef016823945c8495477755c62a4a4ebec82ad2f862ce23794b27e487f3"
_INHERITED_REPORT_SQL = text(inherited_report.catalog_sql(profiles.DB0063))
_INHERITED_LEGACY_SQL = text(inherited_legacy.CATALOG_SQL)
_RETAINED_SQL = text(retained.CATALOG_SQL)


def _require_schema_source():
    expected = (
        Path(__file__).resolve().parents[1]
        / "app/domain/native_retained_report_schema_v64.py"
    )
    actual = Path(retained.__file__)
    if (
        actual != expected
        or actual.is_symlink()
        or actual.is_junction()
        or sha256(actual.read_bytes()).hexdigest() != _DOMAIN_SHA256
        or retained.REPORT_BODY_SHA256 != _REPORT_BODY_SHA256
        or retained.LEGACY_BODY_SHA256 != _LEGACY_BODY_SHA256
    ):
        raise ValueError("retained_report64_source_changed") from None
    _PREVIOUS._check_source()


def _locked_stopped_state(head):
    if head == down_revision:
        _OPERATIONAL._transition(head)
    else:
        if op.get_context().as_sql is not False:
            raise ValueError("retained_report64_online_owner_required") from None
        op.execute(_OPERATIONAL._LOCK_VERSION)
        op.execute(_OPERATIONAL._LOCK_INVENTORY)

    connection = op.get_bind()
    heads, owner, direct_owner = connection.execute(_CONFIGURATION._HEAD_OWNER).one()
    if heads != [head] or type(owner) is not int or direct_owner is not True:
        raise ValueError("retained_report64_head_or_owner_refused") from None
    if head == revision:
        _OPERATIONAL._prove_local_stop(connection)
        _CONFIGURATION._require_schema_module()
    writer, _, _ = _CONFIGURATION._catalog(connection, owner, cold_installed=True)
    if (
        type(writer) is not int
        or connection.scalar(
            _PREVIOUS._OWNED_TABLES,
            {"owner": owner, "writer": writer, "tables": list(inherited_legacy.TABLES)},
        )
        is not True
    ):
        raise ValueError("retained_report64_legacy_acl_refused") from None
    return connection, owner, writer


def _inherited_catalog(connection, *, owner, writer):
    report = connection.scalar(_INHERITED_REPORT_SQL)
    # This catalog describes inherited functions and tables without a head field.
    inherited_report.observe_catalog(
        report,
        owner=owner,
        actor=writer,
        owner_mode=False,
        profile=profiles.DB0063,
        writer=writer,
    )
    legacy = connection.scalar(_INHERITED_LEGACY_SQL)
    inherited_legacy.observe_catalog(legacy, owner=owner, writer=writer)
    return report, legacy


def _transition(*, installing):
    _require_schema_source()
    connection, owner, writer = _locked_stopped_state(
        down_revision if installing else revision
    )
    inherited = _inherited_catalog(connection, owner=owner, writer=writer)
    actual = connection.scalar(_RETAINED_SQL)
    if installing:
        if actual != []:
            raise ValueError("retained_report64_existing_definition") from None
        name = connection.scalar(_PREVIOUS._ROLE_NAME, {"writer": writer})
        if type(name) is not str or not name:
            raise ValueError("retained_report64_writer_missing") from None
        identifier = connection.dialect.identifier_preparer.quote_identifier(name)
        for signature, definition in (
            (retained.REPORT_SIGNATURE, retained.REPORT_SQL),
            (retained.LEGACY_SIGNATURE, retained.LEGACY_SQL),
        ):
            op.execute(definition)
            op.execute(f"REVOKE ALL ON FUNCTION {signature} FROM PUBLIC")
            op.execute(f"GRANT EXECUTE ON FUNCTION {signature} TO {identifier}")
        retained.observe_catalog(
            connection.scalar(_RETAINED_SQL), owner=owner, writer=writer
        )
    else:
        retained.observe_catalog(actual, owner=owner, writer=writer)
        for signature in (retained.REPORT_SIGNATURE, retained.LEGACY_SIGNATURE):
            op.execute(f"DROP FUNCTION {signature} RESTRICT")
        if connection.scalar(_RETAINED_SQL) != []:
            raise ValueError("retained_report64_definition_retained") from None

    if _inherited_catalog(connection, owner=owner, writer=writer) != inherited:
        raise ValueError("retained_report64_inherited_catalog_changed") from None


def upgrade():
    _transition(installing=True)


def downgrade():
    _transition(installing=False)
