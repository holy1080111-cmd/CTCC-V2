"""Owner upgrade state transitions using synthetic files and no database."""

from __future__ import annotations

import hashlib
import io
import tarfile
from contextlib import asynccontextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import native_owner_upgrade_0056_v1 as subject

_CLUSTER = "12345678901234567890"


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _pins(manifest_sha="a" * 64):
    route = subject.OwnerRoutePinsV1(
        source_manifest_sha256=manifest_sha,
        ca_sha256="b" * 64,
        cluster_system_identifier_sha256=_sha(_CLUSTER.encode("ascii")),
        host="synthetic.example.invalid",
        port=5432,
        database="ctcc_synthetic",
        owner="ctcc_owner",
        database_oid=16385,
        owner_oid=16384,
        database_head="0055",
    )
    return subject.OwnerUpgradePinsV1("c" * 40, "d" * 40, "e" * 64, route)


def _upgrade_pins():
    pins = _pins()
    return subject.OwnerUpgradePinsV2(
        pins.source_commit,
        pins.source_tree,
        pins.source_archive_sha256,
        pins.route,
        ("demo_writer", "demo_custody", "demo_frame"),
        (20001, 20002, 20003),
    )


def _row(pins, head, read_only="off"):
    return (
        pins.route.owner,
        pins.route.owner,
        pins.route.database,
        pins.route.port,
        pins.route.owner_oid,
        pins.route.database_oid,
        pins.route.owner_oid,
        True,
        "TLSv1.3",
        read_only,
        head,
        _CLUSTER,
    )


def test_default_cli_refuses_before_opening_any_input(capsys, monkeypatch):
    monkeypatch.setattr(subject, "_load_pins", lambda *a: pytest.fail("input opened"))
    assert subject.main([]) == 1
    assert capsys.readouterr().out.strip() == (
        '{"status":"REFUSED","code":"native_owner_0056_upgrade_refused"}'
    )


def test_inventory_and_upgrade_are_explicit_and_mutually_exclusive(monkeypatch):
    monkeypatch.setattr(
        subject, "_load_upgrade_pins_v2", lambda *a: pytest.fail("input opened")
    )
    inspect = "--inspect-reviewed-native-owner-0055"
    upgrade = "--upgrade-reviewed-native-owner-0055-to-0056"
    assert subject.main([inspect, upgrade]) == 1
    assert subject.main(["--upgrade-reviewed-native-owner-0055"]) == 1
    assert subject.main(["--inspect-reviewed-native-owner"]) == 1


@pytest.mark.asyncio
async def test_changed_inventory_fails_closed(monkeypatch):
    observations = iter([{"logical_sha256": "a" * 64}, {"logical_sha256": "b" * 64}])

    async def read(owner, pins, head):
        assert head == "0055"
        return next(observations)

    monkeypatch.setattr(subject, "_readonly_inventory_v2", read)
    with pytest.raises(subject.NativeOwnerUpgradeRefusal):
        await subject._inspect_stopped_inventory_v2(object(), _upgrade_pins())


@pytest.mark.parametrize(
    ("error", "exit_code", "terminal"),
    (
        (
            subject.NativeOwnerUpgradeCommitUnknown,
            3,
            '{"status":"INCOMPLETE","code":"native_owner_0056_commit_outcome_unknown"}',
        ),
        (
            subject.NativeOwnerUpgradePostcommitIncomplete,
            4,
            '{"status":"INCOMPLETE","code":"native_owner_0056_committed_readback_required"}',
        ),
    ),
)
def test_cli_commit_uncertainty_has_distinct_fixed_terminal(
    capsys, monkeypatch, error, exit_code, terminal
):
    monkeypatch.setattr(subject, "_load_upgrade_pins_v2", lambda *args: _upgrade_pins())

    def stop_before_any_runtime(coroutine):
        coroutine.close()
        raise error("private database detail")

    monkeypatch.setattr(subject.asyncio, "run", stop_before_any_runtime)
    assert subject.main(["--upgrade-reviewed-native-owner-0055-to-0056"]) == exit_code
    assert capsys.readouterr().out.strip() == terminal


def test_archive_reconstructs_git_tree_and_checks_every_manifest_row(
    tmp_path, monkeypatch
):
    root = tmp_path / "source"
    root.mkdir()
    code = b"print('synthetic')\n"
    manifest = _sha(code).encode("ascii") + b"  a.py\n"
    (root / "MANIFEST.sha256").write_bytes(manifest)
    archive_path = tmp_path / "source.tar"
    with tarfile.open(archive_path, "w", pax_headers={"comment": "c" * 40}) as tar:
        for name, raw in (("a.py", code), ("MANIFEST.sha256", manifest)):
            info = tarfile.TarInfo(name)
            info.mode = 0o644
            info.size = len(raw)
            tar.addfile(info, io.BytesIO(raw))
    with tarfile.open(archive_path, "r:") as tar:
        tree = subject.archive_checks.archive_tree(tar)
    pins = subject.OwnerUpgradePinsV1(
        "c" * 40,
        tree,
        _sha(archive_path.read_bytes()),
        _pins(_sha(manifest)).route,
    )
    monkeypatch.setattr(subject, "_SOURCE", root)
    subject._verify_reviewed_archive(pins, archive_path)
    (root / "MANIFEST.sha256").write_bytes(b"0" * 64 + b"  a.py\n")
    with pytest.raises(subject.NativeOwnerUpgradeRefusal):
        subject._verify_reviewed_archive(pins, archive_path)


@pytest.mark.parametrize("changed", ["owner", "ssl", "head", "read_only", "cluster"])
def test_transaction_profile_denies_any_changed_identity(changed):
    pins = _pins()
    row = list(_row(pins, "0055"))
    index = {"owner": 1, "ssl": 7, "head": 10, "read_only": 9, "cluster": 11}[changed]
    row[index] = "changed"
    with pytest.raises(subject.NativeOwnerUpgradeRefusal):
        subject._checked_profile(tuple(row), pins.route, "0055", read_only=False)


@pytest.mark.parametrize("head", [("0055",), ("0056",)])
def test_migration_graph_rechecks_exact_predecessor_and_source_scope(monkeypatch, head):
    events = []
    before, after = object(), object()

    def check_scope(connection, root, scope):
        events.append("BEFORE_SCOPE" if scope is before else "AFTER_SCOPE")

    class Migration:
        def get_current_heads(self):
            return head

        def begin_transaction(self):
            return nullcontext()

        def run_migrations(self):
            events.append("MIGRATE")
            options["fn"](head, None)

    def configure(connection, *, opts):
        nonlocal options
        options = opts
        events.append("MIGRATION_CONTEXT")
        return Migration()

    def upgrade_revs(target, heads):
        assert target == "0056" and heads == ("0055",)
        events.append("EXACT_0056_REVISION")

    options = {}
    monkeypatch.setattr(subject.scopes, "verify_database_scope", check_scope)
    monkeypatch.setattr(
        subject, "MigrationContext", SimpleNamespace(configure=configure)
    )
    monkeypatch.setattr(
        subject, "Operations", SimpleNamespace(context=lambda migration: nullcontext())
    )
    if head == ("0055",):
        subject._upgrade_exact_0055(
            object(), before, after, SimpleNamespace(_upgrade_revs=upgrade_revs)
        )
        assert events == [
            "BEFORE_SCOPE",
            "MIGRATION_CONTEXT",
            "MIGRATE",
            "EXACT_0056_REVISION",
            "AFTER_SCOPE",
        ]
    else:
        with pytest.raises(subject.NativeOwnerUpgradeRefusal):
            subject._upgrade_exact_0055(object(), before, after, object())
        assert events == ["BEFORE_SCOPE", "MIGRATION_CONTEXT"]


def _fake_commit(monkeypatch, *, fail_at=None):
    from scripts import native_owner_upgrade_0057_v1 as shared

    pins = _upgrade_pins()
    events = []

    class Transaction:
        async def commit(self):
            events.append("COMMIT")
            if fail_at == "commit":
                raise RuntimeError("private database detail")

        async def rollback(self):
            events.append("ROLLBACK")

    class Connection:
        def __init__(self):
            self.reads = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def begin(self):
            events.append("BEGIN")
            return Transaction()

        async def begin_nested(self):
            events.append("SAVEPOINT")
            return SimpleNamespace(rollback=rollback_savepoint)

        async def exec_driver_sql(self, statement):
            events.append(statement)
            if fail_at == "lock" and statement == subject._LOCK_REVISION:
                raise RuntimeError("private database detail")

        async def execute(self, statement):
            if statement is subject._PROFILE_SQL:
                head = "0055" if self.reads == 0 else "0056"
                self.reads += 1
                events.append("PROFILE_" + head)
                return SimpleNamespace(one=lambda: _row(pins, head))
            assert statement is subject._OWNER_LOCK
            events.append("ADVISORY_LOCK")

        async def scalar(self, statement, *args):
            assert statement is subject._SAFE_MARKER_V2
            events.append("NATIVE_HEAP_METADATA")
            return True

        async def run_sync(self, fn, *args):
            events.append("MIGRATE")
            fn(None, *args)

    class Engine:
        def connect(self):
            return Connection()

    async def rollback_savepoint():
        events.append("ROLLBACK_SAVEPOINT")
        if fail_at == "savepoint":
            raise RuntimeError("private database detail")

    async def inventory(connection, pins, head, *, read_only):
        events.append("PROFILE_" + head)
        if fail_at == "rollback_readback" and events.count("PROFILE_0055") == 2:
            return {"changed": True}
        return {"logical_sha256": "a" * 64, "head": head}

    async def lock(*args, **kwargs):
        events.append("TABLE_LOCKS")

    def preserved(before, after):
        events.append("PRESERVED")
        if fail_at == "preservation":
            raise RuntimeError("private database detail")

    monkeypatch.setattr(shared, "_relations", lock)
    monkeypatch.setattr(subject, "_inventory_v2", inventory)
    monkeypatch.setattr(subject, "_preserved_v2", preserved)
    monkeypatch.setattr(
        subject,
        "_upgrade_exact_0055",
        lambda *args: events.append("CHECKED_0055_TO_0056"),
    )
    route = SimpleNamespace(url="synthetic", tls=object())
    return (
        pins,
        (route, object(), object(), object()),
        events,
        Engine(),
        {"logical_sha256": "a" * 64, "head": "0055"},
    )


@pytest.mark.asyncio
async def test_single_transaction_locks_checks_migrates_then_commits(monkeypatch):
    pins, prepared, events, engine, expected = _fake_commit(monkeypatch)
    await subject._commit_once(prepared, pins, engine, expected)
    assert events.index("ADVISORY_LOCK") < events.index(subject._LOCK_REVISION)
    assert events.index("PROFILE_0055") < events.index("MIGRATE")
    assert events.index("CHECKED_0055_TO_0056") < events.index("PROFILE_0056")
    assert events.index("PROFILE_0056") < events.index("COMMIT")
    assert events.index("TABLE_LOCKS") < events.index("PROFILE_0055")
    assert events.count("MIGRATE") == 2 and events.count("PRESERVED") == 2
    assert events.index("ROLLBACK_SAVEPOINT") < events.index("COMMIT")
    assert events.count("COMMIT") == 1 and "ROLLBACK" not in events


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stage", "expected"),
    (
        ("lock", subject.NativeOwnerUpgradeRefusal),
        ("commit", subject.NativeOwnerUpgradeCommitUnknown),
        ("savepoint", subject.NativeOwnerUpgradeRefusal),
        ("rollback_readback", subject.NativeOwnerUpgradeRefusal),
        ("preservation", subject.NativeOwnerUpgradeRefusal),
    ),
)
async def test_failure_stage_is_fixed_and_never_retries(monkeypatch, stage, expected):
    pins, prepared, events, engine, inventory = _fake_commit(monkeypatch, fail_at=stage)
    with pytest.raises(expected) as caught:
        await subject._commit_once(prepared, pins, engine, inventory)
    assert "private database detail" not in str(caught.value)
    assert events.count("COMMIT") == (1 if stage == "commit" else 0)
    assert events.count("ROLLBACK") == (0 if stage == "commit" else 1)


@pytest.mark.asyncio
async def test_postcommit_readback_failure_is_incomplete_not_second_upgrade(
    monkeypatch,
):
    pins = _upgrade_pins()
    route = SimpleNamespace(
        url="synthetic",
        source_head="0056",
        manifest_sha256=pins.route.source_manifest_sha256,
        migration_sha256="f" * 64,
        route_sha256="1" * 64,
    )
    prepared = (route, object(), object(), object())
    phases = []
    monkeypatch.setattr(subject, "_prepared", lambda *args: prepared)
    monkeypatch.setattr(
        subject, "_require_positive_private_file_v2", lambda *args: None
    )

    async def preflight(*args, **kwargs):
        phases.append("PREFLIGHT")
        return {
            "schema": "ctcc.native_owner_0056.route_preflight.v1",
            "status": "PASS",
            "source_head": "0056",
            "source_manifest_sha256": route.manifest_sha256,
            "migration_sha256": route.migration_sha256,
            "database_head": pins.route.database_head,
            "route_sha256": route.route_sha256,
            "cluster_system_identifier_sha256": pins.route.cluster_system_identifier_sha256,
            "ca_sha256": pins.route.ca_sha256,
            "independent_readonly_observations": 2,
            "database_owner_verified": True,
            "schema_drift_verified": False,
            "owner_provision_verified": False,
            "startup_admission": False,
            "execution_authority": False,
        }

    async def commit(*args):
        phases.append("COMMITTED")

    async def readback(*args):
        phases.append("READBACK")
        raise RuntimeError("private database detail")

    monkeypatch.setattr(subject, "preflight_owner_route_0056_v1", preflight)
    monkeypatch.setattr(subject, "_commit_once", commit)
    monkeypatch.setattr(subject, "_independent_readback", readback)

    async def resources(*args):
        return object(), object()

    async def roles(*args):
        return "unchanged"

    async def inventory(*args):
        return {"before": "synthetic"}

    monkeypatch.setattr(subject, "_configured_resources_v2", resources)
    monkeypatch.setattr(subject, "_role_observation_v2", roles)
    monkeypatch.setattr(subject, "_readonly_inventory_v2", inventory)

    @asynccontextmanager
    async def marker(*args):
        yield object()

    monkeypatch.setattr(subject, "_marker_checked_v2", marker)
    with pytest.raises(subject.NativeOwnerUpgradePostcommitIncomplete) as caught:
        await subject.upgrade_owner_0055_to_0056_v1(
            pins,
            owner_dsn_file=Path("synthetic-dsn"),
            ca_file=Path("synthetic-ca"),
            source_archive_file=Path("synthetic-archive"),
        )
    assert phases == ["PREFLIGHT", "COMMITTED", "READBACK"]
    assert "private database detail" not in str(caught.value)
