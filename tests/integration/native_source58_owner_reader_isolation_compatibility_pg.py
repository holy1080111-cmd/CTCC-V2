"""Measure the exact successor observer closure on disposable TLS DB0055/0056."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import traceback
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from app.domain import collector_current_0055_catalog_v1 as current55
from app.domain import collector_current_0056_inherited_catalog_v1 as current56
from scripts import historical0056_owner_source_on_0058_v1 as historical
from scripts import native_owner_upgrade_0056_v1 as owner
from tests.integration import test_canonical0055_catalog_reference_v1_pg as empty55
from tests.integration import test_gate3_fitted_candidate_custody_pg as tls_lab
from tests.integration import test_native_owner_upgrade_0056_v2_pg as lab

_RESULT = Path("/run/result/source58-owner-reader-compatibility.json")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.asyncio,
    pytest.mark.skipif(
        sys.platform != "linux"
        or os.environ.get("CTCC_OWNER_READER_ISOLATION_COMPATIBILITY") != str(_RESULT),
        reason="requires the exact disposable native catalog measurement profile",
    ),
]
_actual57_lab = lab._actual57_lab
_actual56_owner_profile_lab = lab._actual56_owner_profile_lab
_actual55_v2_lab = lab._actual55_v2_lab
ROOT = Path(__file__).resolve().parents[2]
OLD = {
    "collector_current_0055_catalog_v1.py": "fa7e80105102a9eca72176c7c9243c604d275020fae37dd4fbd12f7a81d28652",
    "collector_current_0056_inherited_catalog_v1.py": "d2a489a59510e684b8b2efeea84929aacdd4f3b328a9678fffca78d9b94ea1ca",
}
NEW = {
    "collector_current_0055_catalog_v1.py": "e27ea4f7ff2577b81d3f6d920436f8054266629846549e074fed9ef1668d9a04",
    "collector_current_0056_inherited_catalog_v1.py": "a89bba7cc6f0917b65f30435f0711d374a8f4ac5be3f73ac97bcc86cdd6cad23",
}

_SUCCESSOR_DEPENDENCIES = {
    "app/core/native_role_preflight_0056_full_diagnostic_v1.py": "9ccb0b9e759724471c97d23d10345b54bc3410d0df1a008a31cb6f570e92cfac",
    "app/core/native_role_witness_0056_v1.py": "e860e71cda0445242179fd1cbf04d0a77e95ad6553ef6ff602d28efd0724ddbb",
    "app/domain/g12_custody_catalog_0057_v1.py": "1747b37b882079d552fb76b762c190a92bf64ef9a8bf2b940aa70ed8ee94abcd",
    "app/domain/native_database_profile_v1.py": "b196b83d57a9e3567d572f69568e615138f20a6584e71559ecaea7e6c044d90c",
    "app/domain/native_protective_catalog_0058_v1.py": "dda1d661607f07765fee47d5c11bcfa5d1c1f8b652f6bae4f1cf3f2327ce7826",
    "scripts/current0057_native_g12_acl_v1.py": "d7cbd9d4ee6f356a7637f96b7cda63709eed546078c835288dc294c56c46644d",
}


_LEGACY_REPLAY = r"""
import hashlib, json, sys, traceback
from pathlib import Path

def diagnostic(kind, error, tb):
    cause = error.__context__ or error
    coordinates = [(Path(item.filename).name, item.name, item.lineno)
                   for item in traceback.extract_tb(cause.__traceback__ or tb)[-8:]]
    print(json.dumps([globals().get('head','setup'), globals().get('phase','setup'),
                      type(cause).__name__, coordinates]), file=sys.stderr)

sys.excepthook = diagnostic
root, project = map(Path, sys.argv[1:])
sys.path.insert(0, str(root))
sys.path.append(str(project))
from app.domain import collector_current_0055_catalog_v1 as old55
from app.domain import collector_current_0056_inherited_catalog_v1 as old56
assert old56.inherited is old55

def frame(maximum):
    raw = sys.stdin.buffer.readline(maximum + 2)
    assert 1 < len(raw) <= maximum + 1 and raw.endswith(b'\n')
    return json.loads(raw)

source = frame(4096)
observed_source = {}
for module in (old55, old56):
    path = Path(module.__file__)
    assert path.parent == root / 'app/domain'
    observed_source[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
assert observed_source == source

def observe55_writer(value):
    return old55.observe_actual_writer_catalog(value, read_only='on')

def rejects(callback, value):
    try:
        callback(value)
    except old55.Current0055CatalogError:
        return True
    return False

rows = {}
for head, owner, writer in (
    ('0055', old55.observe_actual_owner_catalog, observe55_writer),
    ('0056', old56.observe_owner_installation_0056, old56.observe_writer_0056),
):
    rows[head] = {}
    for phase, callback, denial in (
        ('owner_rc', owner, False), ('writer_rc', writer, False),
        ('owner_rr', owner, True), ('writer_rr', writer, True),
    ):
        observed_head, observed_phase, value = frame(6000000)
        assert (observed_head, observed_phase) == (head, phase)
        if denial:
            rows[head][phase + '_denied'] = rejects(callback, value)
        else:
            rows[head][phase] = callback(value)
assert sys.stdin.buffer.read(1) == b''
print(json.dumps(rows, sort_keys=True, separators=(',',':')))
"""


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _observer_inventory():
    original = historical._REVIEWED_SOURCE58_FILES
    expected = {
        **original,
        **_SUCCESSOR_DEPENDENCIES,
        **{f"app/domain/{name}": digest for name, digest in NEW.items()},
    }
    assert expected.keys() == original.keys()
    actual = {name: _sha(historical.previous._read(ROOT, name)) for name in expected}
    assert actual == expected
    return actual, _sha(historical.previous._read(ROOT, "MANIFEST.sha256"))


def _canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, separators=(",", ":")
    ).encode("ascii")


def _legacy_refusal(raw):
    if 0 < len(raw) <= 2048:
        try:
            head, phase, kind, coordinates = json.loads(raw)
            if (
                head in ("0055", "0056", "setup")
                and phase in ("owner_rc", "writer_rc", "owner_rr", "writer_rr", "setup")
                and re.fullmatch(r"[A-Za-z_]+", kind)
                and type(coordinates) is list
                and len(coordinates) <= 8
                and all(
                    re.fullmatch(r"[A-Za-z0-9_<>.-]+", name)
                    and re.fullmatch(r"[A-Za-z0-9_<>.-]+", function)
                    and type(line) is int
                    and line > 0
                    for name, function, line in coordinates
                )
            ):
                pytest.fail(
                    f"legacy_reader_subprocess_refused:{head}:{phase}:{kind}:{coordinates}",
                    pytrace=False,
                )
        except (TypeError, ValueError):
            pass
    pytest.fail("legacy_reader_subprocess_refused", pytrace=False)


def _legacy_replay(snapshot, directory):
    shutil.copytree(
        ROOT / "app", directory / "app", ignore=shutil.ignore_patterns("__pycache__")
    )
    for name, digest in OLD.items():
        assert _sha((ROOT / "app/domain" / name).read_bytes()) == NEW[name]
        frozen = (
            ROOT / "tests/fixtures/source58_legacy_owner_reader" / (name + ".txt")
        ).read_bytes()
        assert _sha(frozen) == digest
        (directory / "app/domain" / name).write_bytes(frozen)
    frames = [_canonical(OLD)]
    for head in ("0055", "0056"):
        for phase in ("owner_rc", "writer_rc", "owner_rr", "writer_rr"):
            raw = _canonical([head, phase, snapshot[head][phase]])
            assert 0 < len(raw) <= 6_000_000
            frames.append(raw)
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", _LEGACY_REPLAY, str(directory), str(ROOT)],
        input=b"\n".join(frames) + b"\n",
        capture_output=True,
        check=False,
        timeout=35,
        env={"PATH": os.defpath, "LC_ALL": "C.UTF-8", "TZ": "UTC"},
        cwd=directory,
    )
    if result.returncode != 0:
        _legacy_refusal(result.stderr)
    assert not result.stderr and 0 < len(result.stdout) <= 65536
    return json.loads(result.stdout)


async def _capture(engine, query, expected_isolation):
    async with engine.connect() as connection, connection.begin():
        if expected_isolation == "repeatable read":
            await connection.exec_driver_sql(owner._READBACK_SETTINGS[0])
        else:
            await connection.exec_driver_sql(
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY"
            )
        for command in owner._READBACK_SETTINGS[1:]:
            await connection.exec_driver_sql(command)
        await connection.exec_driver_sql("SET LOCAL synchronous_commit='on'")
        assert (
            await connection.scalar(
                text("""SELECT EXISTS(
            SELECT 1 FROM pg_catalog.pg_stat_ssl
            WHERE pid=pg_catalog.pg_backend_pid() AND ssl)""")
            )
            is True
        )
        value = await connection.scalar(text(query))
        for key in ("issued", "lineage"):
            assert value[key]["server"]["isolation"] == expected_isolation
            assert value[key]["server"]["read_only"] == "on"
            assert value[key]["server"]["database"] == engine.url.database
        return value


def _writer55(value):
    return current55.observe_actual_writer_catalog(value, read_only="on")


def _admit(callback, value, *, phase):
    try:
        return callback(value)
    except current55.Current0055CatalogError as error:
        cause = error.__context__ or error
        coordinates = [
            (Path(frame.filename).name, frame.name, frame.lineno)
            for frame in traceback.extract_tb(cause.__traceback__)[-8:]
        ]
        pytest.fail(f"{phase}:{type(cause).__name__}:{coordinates}", pytrace=False)


def _publish(evidence):
    target = _RESULT
    assert os.environ["CTCC_OWNER_READER_ISOLATION_COMPATIBILITY"] == str(target)
    assert (
        target.parent.is_dir() and target.parent.resolve(strict=True) == target.parent
    )
    payload = _canonical(evidence)
    with target.open("xb") as stream:
        assert stream.write(payload) == len(payload)
        stream.flush()
        os.fsync(stream.fileno())
    assert target.read_bytes() == payload


@pytest.fixture
async def _fresh_pregrant_owner():
    url, tls = tls_lab._isolated_tls_database_config()
    database = "ctcc_reader_pregrant_" + uuid4().hex[:12]
    assert (url.username, url.database, url.port) == ("ctcc", "ctcc", 5432)
    settings = {
        "poolclass": NullPool,
        "connect_args": {"ssl": tls},
        "hide_parameters": True,
    }
    admin = create_async_engine(url, **settings)
    review = create_async_engine(url.set(database=database), **settings)
    created = False
    try:
        async with admin.connect() as connection:
            await connection.execution_options(isolation_level="AUTOCOMMIT")
            await connection.exec_driver_sql(
                f'CREATE DATABASE "{database}" TEMPLATE template0'
            )
            created = True
        async with review.begin() as connection:
            await connection.run_sync(empty55._upgrade_canonical55)
        yield review
    finally:
        await review.dispose()
        try:
            if created:
                async with admin.connect() as connection:
                    await connection.execution_options(isolation_level="AUTOCOMMIT")
                    await connection.exec_driver_sql(f'DROP DATABASE "{database}"')
        finally:
            await admin.dispose()


async def test_actual_source58_rc_owner_writer_and_explicit_owner_rr_match_frozen_readers(
    _actual55_v2_lab,
    _fresh_pregrant_owner,
    tmp_path,
):
    reviewed_observers, source_manifest = _observer_inventory()
    granted_owner, selected, _pins, prepared = _actual55_v2_lab
    writer = selected.writer_factory.kw["bind"]
    assert (
        granted_owner.url.database
        == writer.url.database
        != _fresh_pregrant_owner.url.database
    )
    snapshot, compat, records = {}, {}, {}
    for head, module, observe_owner, observe_writer in (
        ("0055", current55, current55.observe_actual_owner_catalog, _writer55),
        (
            "0056",
            current56,
            current56.observe_owner_installation_0056,
            current56.observe_writer_0056,
        ),
    ):
        if head == "0056":
            for route in (_fresh_pregrant_owner, granted_owner):
                async with route.begin() as connection:
                    await connection.run_sync(owner._upgrade_exact_0055, *prepared[1:])
        raw = {
            "owner_rc": await _capture(
                _fresh_pregrant_owner, module.OWNER_CATALOG_SQL, "read committed"
            ),
            "writer_rc": await _capture(
                writer, module.ACTOR_CATALOG_SQL, "read committed"
            ),
            "owner_rr": await _capture(
                _fresh_pregrant_owner, module.OWNER_CATALOG_SQL, "repeatable read"
            ),
            "writer_rr": await _capture(
                writer, module.ACTOR_CATALOG_SQL, "repeatable read"
            ),
        }
        assert raw["owner_rc"]["issued"]["actor"] != raw["writer_rc"]["issued"]["actor"]
        snapshot[head] = raw
        with pytest.raises(current55.Current0055CatalogError):
            observe_owner(raw["owner_rr"])
        with pytest.raises(current55.Current0055CatalogError):
            observe_writer(raw["writer_rr"])
        with pytest.raises(current55.Current0055CatalogError):
            module._observe_owner_repeatable_read_catalog_v1(raw["owner_rc"])
        own_rc = _admit(observe_owner, raw["owner_rc"], phase=f"{head}_owner_rc")
        writer_rc = _admit(observe_writer, raw["writer_rc"], phase=f"{head}_writer_rc")
        own_rr = _admit(
            module._observe_owner_repeatable_read_catalog_v1,
            raw["owner_rr"],
            phase=f"{head}_owner_rr",
        )
        assert own_rr == own_rc
        assert all(
            row["execution_authority"] is False for row in (own_rc, writer_rc, own_rr)
        )
        compat[head] = {
            "owner_rc": own_rc,
            "writer_rc": writer_rc,
            "owner_rr_denied": True,
            "writer_rr_denied": True,
        }
        records[head] = {
            "owner_rc_definitions_sha256": own_rc["native_definitions_sha256"],
            "writer_rc_definitions_sha256": writer_rc["native_definitions_sha256"],
            "owner_rr_definitions_sha256": own_rr["native_definitions_sha256"],
            "legacy_rc_full_observation_exact": True,
            "legacy_and_default_rr_refused": True,
            "explicit_owner_rr_refuses_rc": True,
        }
    assert await asyncio.to_thread(_legacy_replay, snapshot, tmp_path) == compat
    evidence = {
        "schema": "ctcc.source58.owner_reader_isolation_compatibility.v2",
        "source_manifest_sha256": source_manifest,
        "reviewed_observer_sha256": reviewed_observers,
        "observer_scope_semantics": "exact_source_inventory_not_independent_runtime_claim",
        "observed_tls_sessions": 8,
        "separate_phase_databases": True,
        "owner_acl_phase": "pregrant",
        "writer_acl_phase": "granted",
        "frozen_source_commit": "93e648fafbd79fa64bad98f6ab8ebede8653c417",
        "frozen_reader_sha256": OLD,
        "actual_reader_sha256": NEW,
        "heads": records,
        "execution_authority": False,
    }
    assert _observer_inventory() == (reviewed_observers, source_manifest)
    await asyncio.to_thread(_publish, evidence)
