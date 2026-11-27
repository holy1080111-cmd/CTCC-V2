"""Bind the loaded host script sources to the admitted archive's exact bytes."""

import sys
from hashlib import sha256
from importlib._bootstrap_external import _NamespacePath
from importlib.machinery import ModuleSpec, NamespaceLoader
from pathlib import Path
from types import ModuleType

_NATIVE_PACKAGE = "scripts.native_validation"
_NATIVE_SCRIPTS = frozenset(
    (
        "scripts.native_validation.prepare_pg3_fresh_native_v1",
        "scripts.native_validation.run_pg3_fresh_native_v1",
        "scripts.native_validation.test_retained_custody_fresh_acceptance_v1_pg",
    )
)


def _same_source_path(path, expected, relative):
    return path == expected and path.parts[-len(relative) :] == relative


def _require_native_package(module, directory, *, need):
    spec = getattr(module, "__spec__", None)
    locations = getattr(module, "__path__", None)
    need(
        type(module) is ModuleType
        and module.__name__ == _NATIVE_PACKAGE
        and module.__package__ == _NATIVE_PACKAGE
        and getattr(module, "__file__", None) is None
        and type(spec) is ModuleSpec
        and spec.name == _NATIVE_PACKAGE
        and spec.origin is None
        and type(spec.loader) is NamespaceLoader
        and module.__loader__ is spec.loader
        and type(locations) is _NamespacePath
        and locations is spec.submodule_search_locations
        and locations is getattr(spec.loader, "_path", None)
        and directory.is_dir()
        and not directory.is_symlink()
        and not directory.is_junction()
    )
    paths = tuple(locations)
    # python -m and pytest's pythonpath can both supply the same source root.
    need(
        bool(paths)
        and all(
            type(path) is str
            and _same_source_path(
                Path(path), directory, ("scripts", "native_validation")
            )
            for path in paths
        )
    )


def require_loaded_script_sources(files, *, need):
    root = Path(__file__).parent
    need(
        root.is_absolute()
        and root.name == "scripts"
        and root.is_dir()
        and not root.is_symlink()
        and not root.is_junction()
    )
    loaded = dict(sys.modules)
    if _NATIVE_PACKAGE in loaded:
        _require_native_package(
            loaded[_NATIVE_PACKAGE], root / "native_validation", need=need
        )
    for name, module in loaded.items():
        if not name.startswith("scripts.") or name == _NATIVE_PACKAGE:
            continue
        tail = name.removeprefix("scripts.")
        need(
            tail.isidentifier() or name in _NATIVE_SCRIPTS and _NATIVE_PACKAGE in loaded
        )
        relative = Path("scripts") / (tail.replace(".", "/") + ".py")
        expected = root.parent / relative
        filename = getattr(module, "__file__", None)
        need(
            type(module) is ModuleType
            and module.__name__ == name
            and type(filename) is str
        )
        path = Path(filename)
        need(
            _same_source_path(path, expected, relative.parts)
            and not path.is_symlink()
            and not path.is_junction()
            and path.is_file()
        )
        member = files.get(relative.as_posix())
        need(
            type(member) is dict
            and sha256(path.read_bytes()).hexdigest() == member.get("sha256")
        )
