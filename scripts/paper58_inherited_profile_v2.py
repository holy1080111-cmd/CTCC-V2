"""Prepare a Paper application profile that references the original private files."""

from __future__ import annotations

from dataclasses import asdict
from pathlib import Path

from app.config.windows_tool_profile_0058_v1 import _private
from app.core.owned_paper58_runtime_v1 import (
    Paper58DatabaseBinding,
    observe_inherited_paper58_database_v1,
)
from scripts import windows_tool_0058_v1 as package
from scripts.configure_windows_tool_0058_v1 import create_private_root
from scripts.evidence_json import read_evidence_json
from scripts.run_paper58_owned_v1 import (
    _INHERITED_PROFILE_FILE,
    _INHERITED_SCHEMA,
    _PROFILE_FILE,
    _PROFILE_KEYS,
    _SCHEMA,
    _read_secrets,
    _require_pg_inputs,
)


def _original_profile(path, expected_sha256):
    package.need(path.is_absolute() and path.name == _PROFILE_FILE)
    raw = _private(path)
    package.need(package.sha(raw) == expected_sha256)
    document = read_evidence_json(raw)
    package.need(
        type(document) is dict
        and set(document) == _PROFILE_KEYS
        and document["schema"] == _SCHEMA
        and Path(document["package_root"]).is_absolute()
        and type(document["port"]) is int
        and 1024 <= document["port"] <= 65535
    )
    return raw, document


async def measure_original_paper_binding(
    original_profile: Path,
    original_profile_sha256: str,
    expected_system_sha256: str,
) -> Paper58DatabaseBinding:
    """Observe the original ledger behind the active, held operator profile."""
    raw, profile = _original_profile(original_profile, original_profile_sha256)
    package.verify(Path(profile["package_root"]), profile["package_identity_sha256"])
    values = _read_secrets(original_profile, profile, _private)
    binding = await observe_inherited_paper58_database_v1(
        owner_database_url=values["owner_database_url_file"],
        actor_database_url=values["actor_database_url_file"],
        ca_file=Path(profile["ca_file"]),
        ca_sha256=profile["ca_sha256"],
        expected_system_sha256=expected_system_sha256,
    )
    package.need(
        _private(original_profile) == raw
        and _read_secrets(original_profile, profile, _private) == values
    )
    return binding


def prepare_inherited_profile(
    original_profile: Path,
    original_profile_sha256: str,
    candidate_root: Path,
    candidate_identity_sha256: str,
    database_binding: Paper58DatabaseBinding,
) -> Path:
    """Publish a new private pointer without changing either application or the ledger.

    The caller supplies the binding observed under the lifecycle lock. The
    candidate independently checks the live database before recovering Paper.
    """
    package.need(
        type(database_binding) is Paper58DatabaseBinding
        and original_profile.name == _PROFILE_FILE
        and original_profile.is_absolute()
        and candidate_root.is_absolute()
    )
    original_raw, original = _original_profile(
        original_profile, original_profile_sha256
    )
    original_root = Path(original["package_root"])
    package.need(
        original_root.is_absolute()
        and original_root != candidate_root
        and original["package_identity_sha256"] != candidate_identity_sha256
    )
    package.verify(original_root, original["package_identity_sha256"])
    package.verify(candidate_root, candidate_identity_sha256)

    values = _read_secrets(original_profile, original, _private)
    _require_pg_inputs(
        values["owner_database_url_file"],
        values["actor_database_url_file"],
        Path(original["ca_file"]),
        original["ca_sha256"],
    )
    package.need(_private(original_profile) == original_raw)

    document = package.canonical(
        {
            "schema": _INHERITED_SCHEMA,
            "package_root": str(candidate_root),
            "package_identity_sha256": candidate_identity_sha256,
            "original_profile": str(original_profile),
            "original_profile_sha256": original_profile_sha256,
            "database_binding": asdict(database_binding),
        }
    )
    destination = create_private_root() / _INHERITED_PROFILE_FILE
    package.need(_private(original_profile) == original_raw)
    package._new(destination, document)
    package.need(
        _private(destination) == document
        and _private(original_profile) == original_raw
        and _read_secrets(original_profile, original, _private) == values
    )
    return destination
