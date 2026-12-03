"""Exact opt-in Alembic graph for the stopped DB0062 transition."""

from hashlib import sha256
from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory

from scripts import current0061_migration_pin as parent

HEAD = "0062"
PARENT = parent.HEAD
MIGRATION_PATH = (
    "migrations_operational_successor/0062_stopped_operational_transition.py"
)
MIGRATION_SHA256 = "ab50f4cd6190a4c57f7bada317ed4c1254bdcaa2d0e39d3ca58fe941ae025586"


def _require_migration(source):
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
        raise ValueError("operational62_migration_source_changed") from None
    return migration


def successor_migration_config_v1(source: Path) -> Config:
    source = source.resolve(strict=True)
    migration = _require_migration(source)
    config = parent.successor_migration_config_v1(source)
    locations = config.get_main_option("version_locations")
    if type(locations) is not str or not locations:
        raise ValueError("operational62_migration_graph_changed") from None
    config.set_main_option(
        "version_locations",
        "\n".join((locations, str(migration.parent))).replace("%", "%%"),
    )
    graph = ScriptDirectory.from_config(config)
    entry = graph.get_revision(HEAD)
    previous = graph.get_revision(PARENT)
    if (
        graph.get_heads() != [HEAD]
        or entry is None
        or entry.down_revision != PARENT
        or Path(entry.path) != migration
        or previous is None
        or previous.down_revision != parent.PARENT
        or Path(previous.path) != source / parent.MIGRATION_PATH
        or _require_migration(source) != migration
    ):
        raise ValueError("operational62_migration_graph_changed") from None
    return config
