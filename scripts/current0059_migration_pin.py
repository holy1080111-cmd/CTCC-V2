"""Exact, explicit Alembic graph for the retrospective recovery profile."""

from hashlib import sha256
from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory

from scripts import current0058_migration_pin as parent
from scripts.verify_migration_identity import SourceIdentity, source_identity

HEAD = "0059"
PARENT = parent.HEAD
MIGRATION_PATH = "migrations_successor/0059_retrospective_oco_flat.py"
MIGRATION_SHA256 = "9963081001b8c833ea770001c8e5167ba9204344c496c2a12ea00bad00e3412f"


def successor_migration_config_v1(source: Path) -> Config:
    """Open the named successor without changing historical 0058 deployments."""
    source = source.resolve(strict=True)
    migration = source / MIGRATION_PATH
    versions = migration.parent
    expected_parent = SourceIdentity(PARENT, parent.MIGRATION_INVENTORY_SHA256)
    if (
        versions.is_symlink()
        or migration.is_symlink()
        or not migration.is_file()
        or sorted(versions.rglob("*.py")) != [migration]
        or sha256(migration.read_bytes()).hexdigest() != MIGRATION_SHA256
        or source_identity(source) != expected_parent
    ):
        raise ValueError("retrospective59_migration_source_changed") from None

    config = Config(str(source / "alembic.ini"))
    config.set_main_option("path_separator", "newline")
    config.set_main_option(
        "script_location", str(source / "migrations").replace("%", "%%")
    )
    config.set_main_option(
        "version_locations",
        "\n".join(
            str(path).replace("%", "%%")
            for path in (source / "migrations/versions", versions)
        ),
    )
    graph = ScriptDirectory.from_config(config)
    revision = graph.get_revision(HEAD)
    if (
        graph.get_heads() != [HEAD]
        or revision is None
        or revision.down_revision != PARENT
        or Path(revision.path) != migration
        or source_identity(source) != expected_parent
    ):
        raise ValueError("retrospective59_migration_graph_changed") from None
    return config
