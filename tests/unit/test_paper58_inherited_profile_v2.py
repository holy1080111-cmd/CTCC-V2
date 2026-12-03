"""Exercise Paper profile handoff without using an installed ledger or network."""

from dataclasses import asdict, dataclass
from pathlib import Path

import certifi
import pytest

from app.core import owned_paper58_runtime_v1 as runtime
from scripts import paper58_inherited_profile_v2 as producer
from scripts import run_paper58_owned_v1 as launcher

_PRIOR_IDENTITY = "a" * 64
_CANDIDATE_IDENTITY = "b" * 64
_DATABASE = runtime.Paper58DatabaseBinding("c" * 64, 16400, 16401, 16402)
_VALUES = {
    "api_token_file": b"synthetic-paper-access-only",
    "owner_database_url_file": (
        b"postgresql+asyncpg://paper_owner:fixture-1@127.0.0.1:6543/paper_db"
    ),
    "actor_database_url_file": (
        b"postgresql+asyncpg://paper_actor:fixture-2@127.0.0.1:6543/paper_db"
    ),
}


@dataclass
class _Scenario:
    prior: Path
    original_profile: Path
    original_bytes: bytes
    candidate: Path
    destination: Path
    packages: list[tuple[Path, str]]

    def prepare(self, **overrides):
        supplied = {
            "original_profile": self.original_profile,
            "original_profile_sha256": launcher.package.sha(self.original_bytes),
            "candidate_root": self.candidate,
            "candidate_identity_sha256": _CANDIDATE_IDENTITY,
            "database_binding": _DATABASE,
        }
        return producer.prepare_inherited_profile(**(supplied | overrides))


@pytest.fixture
def scenario(tmp_path, monkeypatch):
    prior = tmp_path / "prior-release"
    candidate = tmp_path / "candidate-release"
    original = tmp_path / "original-private"
    destination = tmp_path / "inheritance-private"
    for path in (prior, candidate, original, destination):
        path.mkdir()

    ca = original / "ca.crt"
    begin = b"-----BEGIN CERTIFICATE-----"
    end = b"-----END CERTIFICATE-----"
    certificate = Path(certifi.where()).read_bytes().split(begin, 1)[1].split(end, 1)[0]
    ca.write_bytes(begin + certificate + end + b"\n")
    profile = original / launcher._PROFILE_FILE
    document = {
        "schema": launcher._SCHEMA,
        "package_root": str(prior),
        "package_identity_sha256": _PRIOR_IDENTITY,
        "port": 8102,
        "ca_file": str(ca),
        "ca_sha256": launcher.package.sha(ca.read_bytes()),
        "secret_files_sha256": {},
    }
    for key, value in _VALUES.items():
        file = original / launcher._SECRET_FILES[key]
        file.write_bytes(value)
        document[key] = str(file)
        document["secret_files_sha256"][key] = launcher.package.sha(value)
    original_bytes = launcher.package.canonical(document)
    profile.write_bytes(original_bytes)

    packages = []

    def verify(root, identity):
        expected_identity, commit = {
            prior: (_PRIOR_IDENTITY, "1" * 40),
            candidate: (_CANDIDATE_IDENTITY, "2" * 40),
        }[root]
        assert identity == expected_identity
        packages.append((root, identity))
        return {"source_commit": commit}

    def connect(*_args, **_kwargs):
        pytest.fail("profile preparation must never connect to PostgreSQL")

    monkeypatch.setattr(producer, "create_private_root", lambda: destination)
    monkeypatch.setattr(producer, "_private", Path.read_bytes)
    monkeypatch.setattr(launcher.package, "verify", verify)
    monkeypatch.setattr(runtime, "create_async_engine", connect)
    return _Scenario(prior, profile, original_bytes, candidate, destination, packages)


def test_inherited_profile_pins_both_packages_and_references_original_secrets(scenario):
    source_files = {
        path.name: path.read_bytes()
        for path in scenario.original_profile.parent.iterdir()
    }
    path = scenario.prepare()

    assert path == scenario.destination / launcher._INHERITED_PROFILE_FILE
    assert set(scenario.packages) == {
        (scenario.prior, _PRIOR_IDENTITY),
        (scenario.candidate, _CANDIDATE_IDENTITY),
    }
    expected = {
        "schema": launcher._INHERITED_SCHEMA,
        "package_root": str(scenario.candidate),
        "package_identity_sha256": _CANDIDATE_IDENTITY,
        "original_profile": str(scenario.original_profile),
        "original_profile_sha256": launcher.package.sha(scenario.original_bytes),
        "database_binding": asdict(_DATABASE),
    }
    assert set(expected) == launcher._INHERITED_PROFILE_KEYS
    assert path.read_bytes() == launcher.package.canonical(expected)
    assert list(scenario.destination.iterdir()) == [path]
    assert all(value not in path.read_bytes() for value in _VALUES.values())
    assert {
        path.name: path.read_bytes()
        for path in scenario.original_profile.parent.iterdir()
    } == source_files


@pytest.mark.parametrize(
    "fault", ["profile-digest", "untyped-database", "same-package"]
)
def test_wrong_profile_or_binding_is_rejected_before_publication(scenario, fault):
    overrides = {
        "profile-digest": {"original_profile_sha256": "d" * 64},
        "untyped-database": {"database_binding": asdict(_DATABASE)},
        "same-package": {
            "candidate_root": scenario.prior,
            "candidate_identity_sha256": _PRIOR_IDENTITY,
        },
    }[fault]
    with pytest.raises(launcher.package.WindowsToolRefused):
        scenario.prepare(**overrides)
    assert not list(scenario.destination.iterdir())


def test_original_profile_changed_after_readback_refuses_publication(
    scenario, monkeypatch
):
    def change_source_before_publication():
        scenario.original_profile.write_bytes(scenario.original_bytes + b"\n")
        return scenario.destination

    monkeypatch.setattr(
        producer, "create_private_root", change_source_before_publication
    )
    with pytest.raises(launcher.package.WindowsToolRefused):
        scenario.prepare()
    assert not list(scenario.destination.iterdir())


def test_existing_inherited_profile_is_never_overwritten(scenario):
    path = scenario.prepare()
    previous_bytes = path.read_bytes()
    another_database = runtime.Paper58DatabaseBinding("d" * 64, 16410, 16411, 16412)

    with pytest.raises(FileExistsError):
        scenario.prepare(database_binding=another_database)

    assert path.read_bytes() == previous_bytes


@pytest.mark.parametrize("changed", ["ca.crt", "api_token"])
def test_changed_original_ca_or_secret_is_rejected(scenario, changed):
    (scenario.original_profile.parent / changed).write_bytes(b"changed synthetic bytes")
    with pytest.raises(ValueError):
        scenario.prepare()
    assert not list(scenario.destination.iterdir())


@pytest.mark.asyncio
async def test_original_profile_reselected_during_measurement_denies(
    scenario, monkeypatch
):
    async def measured(**values):
        assert (
            values["owner_database_url"] == _VALUES["owner_database_url_file"].decode()
        )
        assert (
            values["actor_database_url"] == _VALUES["actor_database_url_file"].decode()
        )
        assert values["expected_system_sha256"] == _DATABASE.system_sha256
        scenario.original_profile.write_bytes(scenario.original_bytes + b"\n")
        return _DATABASE

    monkeypatch.setattr(producer, "observe_inherited_paper58_database_v1", measured)
    with pytest.raises(launcher.package.WindowsToolRefused):
        await producer.measure_original_paper_binding(
            scenario.original_profile,
            launcher.package.sha(scenario.original_bytes),
            _DATABASE.system_sha256,
        )
    assert not list(scenario.destination.iterdir())
