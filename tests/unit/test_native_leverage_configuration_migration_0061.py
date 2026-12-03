"""Offline migration dispatch and retained-catalog proof. No PostgreSQL I/O."""

from importlib import import_module
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from alembic.script import ScriptDirectory

from scripts import current0061_migration_pin as pin
from scripts import current0062_migration_pin as operational_pin
from scripts.verify_migration_identity import source_identity

migration = import_module(
    "migrations_configuration_successor.0061_cold_leverage_configuration"
)
ROOT = Path(__file__).resolve().parents[2]
ZERO_ROWS_SHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def test_operational_transition_is_an_explicit_single_edge_after_cold_recovery():
    config = operational_pin.successor_migration_config_v1(ROOT)
    graph = ScriptDirectory.from_config(config)
    assert graph.get_heads() == ["0062"]
    transition = graph.get_revision("0062")
    assert transition.down_revision == "0061"
    assert Path(transition.path) == ROOT / operational_pin.MIGRATION_PATH
    assert ScriptDirectory.from_config(
        pin.successor_migration_config_v1(ROOT)
    ).get_heads() == ["0061"]
    assert source_identity(ROOT).head == "0058"


class OwnerFixture:
    def __init__(self):
        self.database_head = "0060"
        self.cold_installed = False
        self.direct_owner = True
        self.stopped = True
        self.as_sql = False
        self.allow_writer = True
        self.writer = 110
        self.prepared = (1, 0, "c" * 64)
        self.legacy_results_only = True
        self.changed_catalog = False
        self.changed_active_rows = False
        self.statements = []

    def get_context(self):
        return SimpleNamespace(as_sql=self.as_sql)

    def get_bind(self):
        return self

    def execute(self, statement, parameters=None):
        if statement is migration._HEAD_OWNER:
            return SimpleNamespace(
                one=lambda: ([self.database_head], 100, self.direct_owner)
            )
        if statement is migration._PREPARED:
            assert parameters == {"writer": self.writer, "max_revisions": 64}
            rows = self.prepared
            if self.changed_active_rows and len(self.statements) == 2:
                rows = (rows[0], rows[1], "d" * 64)
            return SimpleNamespace(one=lambda: rows)
        expected = (
            migration.cold.downgrade_statements()
            if self.cold_installed
            else migration.cold.upgrade_statements()
        )
        assert statement == migration._LOCK or statement in expected
        self.statements.append(statement)
        if statement != migration._LOCK:
            self.cold_installed = not self.cold_installed

    def scalar(self, statement, parameters=None):
        if statement is migration._PREVIOUS._STOPPED_INVENTORY:
            return self.stopped
        if statement is migration._RESTRICTED_WRITER:
            assert parameters == {"writer": self.writer}
            return self.allow_writer
        if statement is migration._LEGACY_RESULTS_ONLY:
            assert "cold_recovery_schema" in str(statement)
            return self.legacy_results_only
        assert str(statement) == migration.catalog.CATALOG_SQL
        sql = (
            migration.cold.GUARD_SQL_V61
            if self.cold_installed
            else migration.original.GUARD_SQL
        )
        acl = [] if self.writer is None else [[self.writer, 100, "SELECT", False]]
        return {
            "functions": {
                "functions": [
                    {
                        "name": migration._GUARD,
                        "source": sql.split("$f$")[1],
                        "definition": sql,
                        "oid": 255
                        if self.changed_catalog and self.cold_installed
                        else 250,
                    }
                ]
            },
            "tables": [{"acl": acl}],
        }


@pytest.fixture
def owner_fixture(monkeypatch):
    owner = OwnerFixture()
    monkeypatch.setattr(migration, "op", owner)
    check = Mock()
    monkeypatch.setattr(migration.catalog, "observe_catalog", check.legacy)
    monkeypatch.setattr(migration.cold_catalog, "observe_catalog", check.cold)
    return owner, check


@pytest.mark.parametrize("writer", [None, 110])
def test_exact_0060_owner_installs_only_reviewed_guard_and_preserves_inventory(
    owner_fixture, writer
):
    owner, validate_catalog = owner_fixture
    owner.writer = writer
    if writer is None:
        owner.prepared = (0, 0, ZERO_ROWS_SHA)
    migration.upgrade()
    assert owner.statements == [
        migration._LOCK,
        *migration.cold.upgrade_statements(),
    ]
    assert owner.database_head == "0060"  # Alembic advances only after upgrade returns.
    assert owner.cold_installed
    assert validate_catalog.legacy.call_count == validate_catalog.cold.call_count == 1
    for call, sql in (
        (validate_catalog.legacy.call_args, migration.original.GUARD_SQL),
        (validate_catalog.cold.call_args, migration.cold.GUARD_SQL_V61),
    ):
        observed = call.args[0]["functions"]["functions"][0]
        assert observed["source"] == sql.split("$f$")[1]
        assert observed["oid"] == 250
        assert call.kwargs == {
            "owner": 100,
            "actor": 100 if writer is None else writer,
            "owner_mode": writer is None,
        }


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("database_head", "0058", "configuration61_head_or_owner_refused"),
        ("direct_owner", False, "configuration61_head_or_owner_refused"),
        ("stopped", False, "configuration61_local_stop_required"),
        ("prepared", (1, 1, "c" * 64), "configuration61_unresolved_or_changed_intent"),
        ("allow_writer", False, "configuration61_catalog_changed"),
        ("as_sql", True, "configuration61_online_owner_required"),
    ],
)
def test_install_refuses_foreign_or_unproven_state(
    owner_fixture, field, value, message
):
    owner, _ = owner_fixture
    setattr(owner, field, value)
    with pytest.raises(ValueError, match=message):
        migration.upgrade()
    assert not owner.cold_installed
    assert owner.statements in ([], [migration._LOCK])


@pytest.mark.parametrize("change", ["changed_catalog", "changed_active_rows"])
def test_install_refuses_changes_outside_the_exact_guard(owner_fixture, change):
    owner, _ = owner_fixture
    setattr(owner, change, True)
    with pytest.raises(ValueError, match="configuration61_catalog_changed"):
        migration.upgrade()
    assert owner.statements == [migration._LOCK, *migration.cold.upgrade_statements()]


@pytest.mark.parametrize("legacy_only", [True, False])
def test_downgrade_replays_exact_guard_or_refuses_cold_history(
    owner_fixture, legacy_only
):
    owner, _ = owner_fixture
    owner.database_head = "0061"
    owner.cold_installed = True
    owner.legacy_results_only = legacy_only
    if legacy_only:
        migration.downgrade()
        assert owner.statements == [
            migration._LOCK,
            *migration.cold.downgrade_statements(),
        ]
        assert not owner.cold_installed
    else:
        with pytest.raises(
            ValueError, match="configuration61_preserve_cold_recovery_history"
        ):
            migration.downgrade()
        assert owner.statements == [migration._LOCK] and owner.cold_installed


def test_exact_recovery_graph_leaves_default_and_reporting_heads_closed():
    config = pin.successor_migration_config_v1(ROOT)
    graph = ScriptDirectory.from_config(config)
    assert graph.get_heads() == ["0061"]
    assert graph.get_revision("0061").down_revision == "0060"
    assert graph.get_revision("0060").down_revision == "0059"
    assert ScriptDirectory.from_config(
        pin.parent.successor_migration_config_v1(ROOT)
    ).get_heads() == ["0060"]
    assert source_identity(ROOT).head == "0058"


def test_recovery_graph_rejects_changed_migration_bytes(tmp_path):
    original = ROOT / pin.MIGRATION_PATH
    modified = tmp_path / pin.MIGRATION_PATH
    modified.parent.mkdir(parents=True)
    modified.write_bytes(original.read_bytes() + b"\n# changed source\n")
    with pytest.raises(ValueError, match="configuration61_migration_source_changed"):
        pin._migration(tmp_path)


def test_frozen_0055_source_identity_still_accepts_the_recovery_checkout():
    from importlib import import_module

    module = import_module(
        "migrations.versions.0055_operator_recovery_acknowledgements"
    )
    module._extension_identity()


def test_cold_catalog_preserves_actual_guard_fingerprint_and_refuses_legacy(
    monkeypatch,
):
    cold = migration.cold
    body = cold.GUARD_SQL_V61.split("$f$")[1]
    row = {"source": body, "definition": cold.GUARD_SQL_V61, "name": migration._GUARD}
    value = {"functions": {"functions": [row]}}
    structural = Mock(return_value={"definitions": {"functions": {}}})
    monkeypatch.setattr(migration.catalog, "observe_catalog", structural)
    measured = migration.cold_catalog.observe_catalog(
        value, owner=100, actor=110, owner_mode=False
    )
    assert measured["definitions"]["functions"][migration._GUARD] == {
        "definition": cold.GUARD_SQL_V61,
        "body_sha256": cold.GUARD_BODY_SHA256_V61,
    }
    assert row["source"] == body
    row["source"] = migration.original.GUARD_SQL.split("$f$")[1]
    with pytest.raises(ValueError):
        migration.cold_catalog.observe_catalog(
            value, owner=100, actor=110, owner_mode=False
        )
    assert structural.call_count == 1
