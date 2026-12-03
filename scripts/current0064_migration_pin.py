"""Exact opt-in Alembic graph for stopped retained report delivery."""

from hashlib import sha256
from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory

from scripts import current0063_migration_pin as parent

HEAD = "0064"
PARENT = parent.HEAD
MIGRATION_PATH = "migrations_retained_report_successor/0064_retained_report_delivery.py"
MIGRATION_SHA256 = "e902723ec8e9ba337a5782ede124c2981119a8217335d69741e39a21e97db886"


def _require_migration(source: Path) -> Path:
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
        raise ValueError("retained_report64_migration_source_changed") from None
    return migration


def successor_migration_config_v1(source: Path) -> Config:
    source = source.resolve(strict=True)
    migration = _require_migration(source)
    config = parent.successor_migration_config_v1(source)
    locations = config.get_main_option("version_locations")
    if type(locations) is not str or not locations:
        raise ValueError("retained_report64_migration_graph_changed") from None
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
        raise ValueError("retained_report64_migration_graph_changed") from None
    return config
