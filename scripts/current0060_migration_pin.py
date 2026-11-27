"""Exact, explicit Alembic graph for DB0060 retrospective reporting."""

from hashlib import sha256
from pathlib import Path

from alembic.config import Config
from alembic.script import ScriptDirectory

from scripts import current0059_migration_pin as parent

HEAD = "0060"
PARENT = parent.HEAD
MIGRATION_PATH = "migrations_report_successor/0060_retrospective_oco_reporting.py"
MIGRATION_SHA256 = "10837d88aa4ee8447f74c75368af2dbc6e8fbe4b583a0478ef3215a92e3d0760"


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
        raise ValueError("retrospective60_migration_source_changed") from None
    return migration


def successor_migration_config_v1(source: Path) -> Config:
    """Admit DB0060 only in a separately verified, explicit version graph."""
    source = source.resolve(strict=True)
    migration = _migration(source)
    config = parent.successor_migration_config_v1(source)
    locations = (
        source / "migrations/versions",
        (source / parent.MIGRATION_PATH).parent,
        migration.parent,
    )
    config.set_main_option(
        "version_locations",
        "\n".join(str(path).replace("%", "%%") for path in locations),
    )
    graph = ScriptDirectory.from_config(config)
    revision = graph.get_revision(HEAD)
    predecessor = graph.get_revision(PARENT)
    if (
        graph.get_heads() != [HEAD]
        or revision is None
        or revision.down_revision != PARENT
        or Path(revision.path) != migration
        or predecessor is None
        or predecessor.down_revision != parent.PARENT
        or Path(predecessor.path) != source / parent.MIGRATION_PATH
        or _migration(source) != migration
    ):
        raise ValueError("retrospective60_migration_graph_changed") from None
    parent.successor_migration_config_v1(source)
    return config
