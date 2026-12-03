"""Exact explicit Alembic graph for DB0061 stopped leverage recovery."""

from hashlib import sha256
from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory

from scripts import current0060_migration_pin as parent

HEAD = "0061"
PARENT = parent.HEAD
MIGRATION_PATH = (
    "migrations_configuration_successor/0061_cold_leverage_configuration.py"
)
MIGRATION_SHA256 = "624d08562607d7ad52f8ee750dcb2f9ee273b9afe236d387fdef9f4a1751e6ca"


def _migration(source: Path) -> Path:
    migration = source / MIGRATION_PATH
    folder = migration.parent
    if (
        folder.is_symlink()
        or folder.is_junction()
        or migration.is_symlink()
        or migration.is_junction()
        or not migration.is_file()
        or sorted(folder.rglob("*.py")) != [migration]
        or sha256(migration.read_bytes()).hexdigest() != MIGRATION_SHA256
    ):
        raise ValueError("configuration61_migration_source_changed") from None
    return migration


def successor_migration_config_v1(source: Path) -> Config:
    """Build the closed recovery graph without changing the default 0058 graph."""
    source = source.resolve(strict=True)
    migration = _migration(source)
    config = parent.successor_migration_config_v1(source)
    locations = config.get_main_option("version_locations")
    if type(locations) is not str or not locations:
        raise ValueError("configuration61_migration_graph_changed") from None
    config.set_main_option(
        "version_locations",
        "\n".join((locations, str(migration.parent))).replace("%", "%%"),
    )
    graph = ScriptDirectory.from_config(config)
    current = graph.get_revision(HEAD)
    previous = graph.get_revision(PARENT)
    if (
        graph.get_heads() != [HEAD]
        or current is None
        or current.down_revision != PARENT
        or Path(current.path) != migration
        or previous is None
        or previous.down_revision != parent.PARENT
        or Path(previous.path) != source / parent.MIGRATION_PATH
        or _migration(source) != migration
    ):
        raise ValueError("configuration61_migration_graph_changed") from None
    parent.successor_migration_config_v1(source)
    return config
