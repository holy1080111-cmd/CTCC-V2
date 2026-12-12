"""Route an exact Git archive to a closed CI topology; never validation PASS."""

from __future__ import annotations

import argparse
import ast
import hashlib
import io
import json
import re
import tarfile
from pathlib import Path

from scripts import current0058_collection_v1 as collection
from scripts.current_hermetic_contract_dispatch_v1 import _archive_head
from scripts.verify_final_hermetic import archive_files, archive_tree

PG3_NATIVE_SOURCE_FILES = frozenset(
    {
        "scripts/native_validation/prepare_pg3_fresh_native_v1.py",
        "scripts/native_validation/prepare_pg3_fresh_native_v1.sh",
        "scripts/native_validation/run_pg3_fresh_native_v1.py",
    }
)
PG3_NATIVE_MIGRATION_LANE = collection.PG3_NATIVE_SLOTS[0][0]
PG3_NATIVE_STOP_LANE, PG3_NATIVE_STOP_NODE = collection.PG3_NATIVE_SLOTS[1]
PG3_NATIVE_STOP_SOURCE_FILES = frozenset(
    {
        PG3_NATIVE_STOP_NODE.partition("::")[0],
        "tests/retained_custody_fresh_stop_resource_v1.py",
    }
)
PG3_NATIVE_SLOT_SOURCE_FILES = (
    PG3_NATIVE_STOP_SOURCE_FILES
    | {
        "tests/retained_custody_fresh_resource_v1.py",
        "tests/native_pg3_fault_driver_v1.py",
        "tests/native_pg3_migration_faults_v1.py",
        "tests/native_pg3_stop_faults_v1.py",
    }
    | frozenset(node.partition("::")[0] for _, node in collection.PG3_NATIVE_SLOTS)
)
_SELECTOR = "scripts/current0058_collection_v1.py"
_WORKFLOW = ".github/workflows/ctcc-v2-ci.yml"
_DEMO_SOURCE_GUARD = "app/trade_qualification/postpublication_sources_v1.py"
_NATIVE_JOB = re.compile(rb"(?m)^  linux-postgres-native:[ \t]*\r?$")
_LANE_MATRIX = re.compile(
    rb"(?m)^        lane: \$\{\{ fromJSON\(needs\.source-profile\.outputs\.native-pg3-lanes\) \}\}[ \t]*\r?$"
)


def _read_source_member(stream, name):
    member = stream.getmember(name)
    if not member.isfile() or not 0 < member.size <= 1024 * 1024:
        raise ValueError("hermetic_workflow_native_pg3_incomplete")
    with stream.extractfile(member) as handle:
        content = handle.read(member.size + 1)
    if len(content) != member.size:
        raise ValueError("hermetic_workflow_native_pg3_incomplete")
    return content


def _selector_literals(stream, files):
    if _SELECTOR not in files:
        return {}
    literals = {}
    try:
        selector = ast.parse(_read_source_member(stream, _SELECTOR))
        for statement in selector.body:
            if not isinstance(statement, ast.Assign):
                continue
            for target in statement.targets:
                if not isinstance(target, ast.Name) or target.id not in {
                    "PG3_NATIVE_STOP_NODE",
                    "PG3_NATIVE_SLOTS",
                }:
                    continue
                if len(statement.targets) != 1 or target.id in literals:
                    raise ValueError
                literals[target.id] = ast.literal_eval(statement.value)
        if "PG3_NATIVE_SLOTS" not in literals and any(
            isinstance(item, ast.Name) and item.id == "PG3_NATIVE_SLOTS"
            for item in ast.walk(selector)
        ):
            raise ValueError
    except (SyntaxError, ValueError, TypeError):
        raise ValueError("hermetic_workflow_native_pg3_incomplete") from None
    return literals


def _verify_demo_source_pins(stream, files):
    if _DEMO_SOURCE_GUARD not in files:
        return
    try:
        source = ast.parse(_read_source_member(stream, _DEMO_SOURCE_GUARD))
        (declaration,) = (
            statement
            for statement in source.body
            if isinstance(statement, ast.Assign)
            and any(
                isinstance(target, ast.Name) and target.id == "_KNOWN_SOURCE_HASHES"
                for target in statement.targets
            )
        )
        if len(declaration.targets) != 1 or not isinstance(declaration.value, ast.Dict):
            raise ValueError
        pins = ast.literal_eval(declaration.value)
        if (
            not pins
            or len(pins) != len(declaration.value.keys)
            or any(
                type(path) is not str
                or type(digest) is not str
                or re.fullmatch(r"[a-f0-9]{64}", digest) is None
                for path, digest in pins.items()
            )
        ):
            raise ValueError
    except (SyntaxError, TypeError, ValueError):
        raise ValueError("hermetic_workflow_demo_source_pins_invalid") from None
    for path, digest in pins.items():
        if files.get(path, {}).get("sha256") != digest:
            raise ValueError(f"hermetic_workflow_demo_source_pin_mismatch:{path!r}")


def _native_pg3_lanes(stream, head, files):
    native_files = PG3_NATIVE_SOURCE_FILES.intersection(files)
    if native_files and (head != 58 or native_files != PG3_NATIVE_SOURCE_FILES):
        raise ValueError("hermetic_workflow_native_pg3_incomplete")
    declarations = _selector_literals(stream, files)
    if not declarations:
        return [PG3_NATIVE_MIGRATION_LANE] if native_files else []
    if "PG3_NATIVE_SLOTS" in declarations:
        if declarations != {"PG3_NATIVE_SLOTS": collection.PG3_NATIVE_SLOTS}:
            raise ValueError("hermetic_workflow_native_pg3_incomplete")
        required = PG3_NATIVE_SLOT_SOURCE_FILES
        lanes = [lane for lane, _ in collection.PG3_NATIVE_SLOTS]
    else:
        if declarations != {"PG3_NATIVE_STOP_NODE": PG3_NATIVE_STOP_NODE}:
            raise ValueError("hermetic_workflow_native_pg3_incomplete")
        required = PG3_NATIVE_STOP_SOURCE_FILES
        lanes = [PG3_NATIVE_MIGRATION_LANE, PG3_NATIVE_STOP_LANE]
    if not native_files or not required <= files.keys() or _WORKFLOW not in files:
        raise ValueError("hermetic_workflow_native_pg3_incomplete")
    workflow = _read_source_member(stream, _WORKFLOW)
    jobs = list(_NATIVE_JOB.finditer(workflow))
    if len(jobs) != 1:
        raise ValueError("hermetic_workflow_native_pg3_incomplete")
    job_body = re.split(rb"(?m)^  \S", workflow[jobs[0].end() :], maxsplit=1)[0]
    if len(_LANE_MATRIX.findall(job_body)) != 1:
        raise ValueError("hermetic_workflow_native_pg3_incomplete")
    return lanes


def profile(raw, *, commit, tree, archive_sha256):
    if (
        type(raw) is not bytes
        or not 0 < len(raw) <= 128 * 1024 * 1024
        or any(
            type(value) is not str or re.fullmatch(pattern, value) is None
            for value, pattern in (
                (commit, r"[a-f0-9]{40}"),
                (tree, r"[a-f0-9]{40}"),
                (archive_sha256, r"[a-f0-9]{64}"),
            )
        )
        or hashlib.sha256(raw).hexdigest() != archive_sha256
    ):
        raise ValueError("hermetic_workflow_exact_source_required")
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as stream:
        if stream.pax_headers.get("comment") != commit or archive_tree(stream) != tree:
            raise ValueError("hermetic_workflow_exact_git_required")
        head, files = _archive_head(stream), archive_files(stream)
        _verify_demo_source_pins(stream, files)
        native_lanes = _native_pg3_lanes(stream, head, files)
    if head == 58:
        from scripts.current0058_hermetic_contract_v1 import migration_digest

        migration_digest(files)
    elif head == 57:
        from scripts.current0057_hermetic_contract import migration_digest

        migration_digest(files)
    return {
        "schema": "ctcc.hermetic_workflow_profile.v1",
        "source_head": f"{head:04}",
        "postgres_components": list(range(5))
        if head == 58
        else [0, 1, 2]
        if head == 57
        else [0, 1],
        "postgres_native_pg3": bool(native_lanes),
        "postgres_native_pg3_lanes": native_lanes,
        "shard_indices": list(range(8)),
        "validation_admission": False,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--tree", required=True)
    parser.add_argument("--archive-sha256", required=True)
    args = parser.parse_args()
    if (
        args.archive.is_symlink()
        or not args.archive.is_file()
        or not 0 < args.archive.stat().st_size <= 128 * 1024 * 1024
    ):
        raise ValueError("hermetic_workflow_archive_unavailable")
    result = profile(
        args.archive.read_bytes(),
        commit=args.commit,
        tree=args.tree,
        archive_sha256=args.archive_sha256,
    )
    print(json.dumps(result, separators=(",", ":")))


if __name__ == "__main__":
    main()
