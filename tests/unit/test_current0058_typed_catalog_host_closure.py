"""Actual host-source admission must cover the lazily imported typed codec."""

import sys
from pathlib import Path
from types import ModuleType

import pytest

from scripts import current0058_full_hermetic_contract_v1 as contract
from scripts import native_validation
from scripts.native_validation import run_pg3_fresh_native_v1 as native_worker

ROOT = Path(__file__).resolve().parents[2]
HELPER = "scripts/retained0017_catalog_sql_types_v1.py"


def _actual_source_map():
    paths = {ROOT / "scripts" / name for name in contract.HOST_HELPERS}
    # Archive admission supplies the whole source map, including app/__init__
    # and modules that a pinned host helper may import after this map is built.
    paths.update((ROOT / "app").rglob("*.py"))
    for name, module in tuple(sys.modules.items()):
        if name.startswith(("scripts.", "app.")):
            filename = getattr(module, "__file__", None)
            if type(filename) is str:
                path = Path(filename)
                if path.is_relative_to(ROOT):
                    paths.add(path)
    return {
        path.relative_to(ROOT).as_posix(): {
            "sha256": contract.digest(path.read_bytes())
        }
        for path in paths
    }


def test_original_actual_host_admission_accepts_exact_typed_helper_before_lazy_import(
    monkeypatch,
):
    monkeypatch.delitem(
        sys.modules, "scripts.retained0017_catalog_sql_types_v1", raising=False
    )
    assert Path(HELPER).name in contract.HOST_HELPERS
    files = _actual_source_map()
    assert native_worker.MODULE in files
    contract.require_host_code(files)


@pytest.mark.parametrize("mutation", ["missing", "changed"])
def test_missing_or_changed_typed_helper_is_denied_even_before_its_lazy_import(
    monkeypatch, mutation
):
    monkeypatch.delitem(
        sys.modules, "scripts.retained0017_catalog_sql_types_v1", raising=False
    )
    files = _actual_source_map()
    if mutation == "missing":
        del files[HELPER]
    else:
        files[HELPER]["sha256"] = "0" * 64
    with pytest.raises((ValueError, KeyError)):
        contract.require_host_code(files)


@pytest.mark.parametrize("mutation", ["replace", "synchronized-replace", "foreign"])
def test_native_namespace_refuses_spliced_locations(tmp_path, monkeypatch, mutation):
    files = _actual_source_map()
    locations = native_validation.__path__
    if mutation == "foreign":
        monkeypatch.setattr(locations, "_path", [*locations, str(tmp_path)])
    else:
        # Same bytes and a local directory are insufficient for a replacement
        # search-path object detached from the original namespace loader.
        splice = list(locations)
        monkeypatch.setattr(native_validation, "__path__", splice)
        monkeypatch.setattr(
            native_validation.__spec__, "submodule_search_locations", splice
        )
        if mutation == "synchronized-replace":
            monkeypatch.setattr(native_validation.__loader__, "_path", splice)
    with pytest.raises(ValueError, match="current58_hermetic_evidence_invalid"):
        contract.require_host_code(files)


@pytest.mark.parametrize(
    "mutation", ["unknown-namespace", "unknown-module", "filename"]
)
def test_loaded_script_identity_refuses_unknown_or_misnamed_sources(
    monkeypatch, mutation
):
    files = _actual_source_map()
    if mutation == "unknown-namespace":
        name = "scripts.unreviewed_namespace"
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    elif mutation == "unknown-module":
        name = "scripts.native_validation.unreviewed_worker"
        monkeypatch.setitem(sys.modules, name, native_worker)
    else:
        path = Path(native_worker.__file__)
        monkeypatch.setattr(
            native_worker, "__file__", str(path.parent.parent / path.name)
        )
    with pytest.raises(ValueError, match="current58_hermetic_evidence_invalid"):
        contract.require_host_code(files)


@pytest.mark.parametrize("source_part", [-3, -2, -1])
def test_native_loaded_file_requires_exact_source_relative_case(
    monkeypatch, source_part
):
    files = _actual_source_map()
    path = Path(native_worker.__file__)
    parts = list(path.parts)
    parts[source_part] = parts[source_part].upper()
    alias = Path(*parts)
    if sys.platform == "win32":
        assert alias == path  # WindowsPath equality alone permits this rebound case.
    monkeypatch.setattr(native_worker, "__file__", str(alias))
    with pytest.raises(ValueError, match="current58_hermetic_evidence_invalid"):
        contract.require_host_code(files)


def test_native_namespace_requires_exact_source_relative_case(monkeypatch):
    files = _actual_source_map()
    locations = native_validation.__path__
    original = Path(next(iter(locations)))
    alias = original.with_name(original.name.upper())
    if sys.platform == "win32":
        assert alias == original
    monkeypatch.setattr(locations, "_path", [str(alias)])
    with pytest.raises(ValueError, match="current58_hermetic_evidence_invalid"):
        contract.require_host_code(files)


def test_loaded_native_paths_preserve_operating_system_prefix_case_rules(monkeypatch):
    files = _actual_source_map()
    if sys.platform == "win32":
        path = Path(native_worker.__file__)
        root = path.parents[2]
        alias = root.with_name(root.name.swapcase())
        assert alias == root
        monkeypatch.setattr(
            native_worker, "__file__", str(alias / path.relative_to(root))
        )
        locations = native_validation.__path__
        monkeypatch.setattr(
            locations, "_path", [str(alias / "scripts/native_validation")]
        )
    contract.require_host_code(files)


@pytest.mark.parametrize("path_check", ["is_symlink", "is_junction"])
def test_native_namespace_refuses_redirected_directory(monkeypatch, path_check):
    files = _actual_source_map()
    directory = ROOT / "scripts" / "native_validation"
    original = getattr(type(directory), path_check)
    monkeypatch.setattr(
        type(directory), path_check, lambda path: path == directory or original(path)
    )
    with pytest.raises(ValueError, match="current58_hermetic_evidence_invalid"):
        contract.require_host_code(files)
