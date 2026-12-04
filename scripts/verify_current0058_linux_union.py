"""Independently read exact-source58 Docker and required native PG3 evidence."""

from __future__ import annotations

import argparse
import ast
import io
import json
import os
import re
import tarfile
from pathlib import Path

from scripts import current0058_full_hermetic_contract_v1 as contract
from scripts import hermetic_workflow_profile_v1 as topology
from scripts import verify_final_hermetic as shared
from scripts.evidence_json import read_evidence_json
from scripts.native_validation import prepare_pg3_fresh_native_v1 as native_protocol
from scripts.native_validation import run_pg3_fresh_native_v1 as native_worker
from scripts.versioned_hermetic_engine_v1 import HermeticProfileV1
from scripts.versioned_hermetic_union_v1 import verify_union as verify_versioned_union
from tests.retained_custody_fresh_resource_v1 import assert_fresh_acceptance_data_v1
from tests.retained_custody_fresh_stop_resource_v1 import (
    assert_fresh_stop_acceptance_data_v1,
)

_NATIVE_NODE = (
    "tests/integration/test_retained0017_owner_upgrade_0055_v1_pg.py"
    "::test_actual0017_upgrade0055_genuine_outer_rehearsal_commit_and_two_readbacks"
)
_NATIVE_STOP_NODE = (
    "tests/integration/test_retained0055_negative_stop_v1_pg.py"
    "::test_actual0055_negative_stop_preserves_rows_reasons_counters_and_one_uuid_journal"
)
_NATIVE_ROUTES = dict(contract.collection.PG3_NATIVE_SLOTS)
_NATIVE_SCHEMA = "ctcc.current0058.pg3_native_component.v1"
_PYTHON_ELF = "0e6475dfda68a9b2d93501449fc47593ca169010e8f4881577b97463fd0c1263"
_VENDOR_TREE = "f2864cee254e795416117789eda90fd97d6d3c9492fde7090737d08f34a3ae28"
_GITHUB_NUMBER = re.compile(r"[1-9][0-9]{0,19}\Z", re.ASCII)
_NATIVE_ROOT = "ctcc-native-validation"
_NATIVE_FILES = frozenset({"identity.json", "junit.xml", "fresh-custody.json"})
_STOCK_FIELDS = frozenset(
    {
        "schema",
        "status",
        "origin",
        "database_head",
        "row_encoding",
        "exchange_flat",
        "independent_readbacks",
        "commit_attempts",
        "preserved_pg_inputs_read",
        "control_revision",
        "migration_performed",
        "source17_bootstrap_catalog_verified",
        "rehearsal_rolled_back_verified",
        "cold_source_unchanged_verified",
        "distinct_working_copy_verified",
        "owned_server_fast_shutdown_verified",
        "emergency_stop",
        "restart_latch_required",
        "armed",
        "preserved_backup_lineage_verified",
        "schema_upgrade_authorized",
        "account_complete",
        "execution_authority",
        "cold_manifest_sha256",
        "origin_sha256",
        "system_identifier_sha256",
        "before_sha256",
        "after_sha256",
    }
)


def _archive_member(archive, name, *, maximum=1024 * 1024):
    matches = [row for row in archive.getmembers() if row.name == name]
    contract._need(
        len(matches) == 1 and matches[0].isfile() and 0 < matches[0].size <= maximum
    )
    with archive.extractfile(matches[0]) as stream:
        raw = stream.read(maximum + 1)
    contract._need(len(raw) == matches[0].size)
    return raw


def _has_native_selector(selector, name, node):
    markers = [
        item
        for item in selector.body
        if isinstance(item, ast.Assign | ast.AnnAssign)
        and any(
            isinstance(target, ast.Name) and target.id == name
            for target in (
                item.targets if isinstance(item, ast.Assign) else [item.target]
            )
        )
    ]
    contract._need(
        not markers
        or (
            len(markers) == 1
            and isinstance(markers[0], ast.Assign)
            and len(markers[0].targets) == 1
            and isinstance(markers[0].value, ast.Constant)
            and markers[0].value.value == node
        )
    )
    return bool(markers)


def _native_nodes(archive_path, *, commit, tree, manifest_sha256):
    raw = contract._read_archive(archive_path)
    profile = topology.profile(
        raw, commit=commit, tree=tree, archive_sha256=contract.digest(raw)
    )
    contract._need(profile["source_head"] == "0058")
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as archive:
        manifest = _archive_member(archive, "MANIFEST.sha256", maximum=16 * 1024 * 1024)
        contract._need(contract.digest(manifest) == manifest_sha256)
        members = set(archive.getnames())
        selector_bytes = _archive_member(archive, native_protocol.SELECTOR)
        selector = ast.parse(selector_bytes)
        workflow = _archive_member(archive, ".github/workflows/ctcc-v2-ci.yml")
    migration = _has_native_selector(selector, "PG3_NATIVE_NODE", _NATIVE_NODE)
    stop = _has_native_selector(selector, "PG3_NATIVE_STOP_NODE", _NATIVE_STOP_NODE)
    lanes = profile["postgres_native_pg3_lanes"]
    has_fault_slots = any(
        isinstance(statement, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == "PG3_NATIVE_SLOTS"
            for target in statement.targets
        )
        for statement in selector.body
    )
    if has_fault_slots:
        slots = native_protocol.native_slots(selector_bytes)
        contract._need(
            tuple(lanes) == tuple(lane for lane, _ in slots)
            and dict(slots) == _NATIVE_ROUTES
            and profile["postgres_native_pg3"] is True
            and topology.PG3_NATIVE_SOURCE_FILES <= members
            and topology.PG3_NATIVE_STOP_SOURCE_FILES <= members
        )
        return tuple(node for _, node in slots)
    contract._need(
        type(lanes) is list
        and lanes in ([], ["migration"], ["migration", "normal-stop"])
    )
    native_jobs = re.findall(rb"(?m)^  linux-postgres-native:[ \t]*\r?$", workflow)
    sources = set(topology.PG3_NATIVE_SOURCE_FILES)
    present = members & sources
    expected = profile["postgres_native_pg3"]
    contract._need(type(expected) is bool)
    contract._need(
        migration is bool(native_jobs) is expected is bool(lanes)
        and stop is (lanes == ["migration", "normal-stop"])
        and len(native_jobs) <= 1
        and present == (sources if expected else set())
    )
    if stop:
        contract._need(topology.PG3_NATIVE_STOP_SOURCE_FILES <= members)
    return tuple(_NATIVE_ROUTES[lane] for lane in lanes)


def _native_component(
    attachment,
    *,
    commit,
    tree,
    manifest_sha256,
    github_run_id,
    github_run_attempt,
    node=_NATIVE_NODE,
):
    need = contract._need
    lanes_by_node = {value: lane for lane, value in _NATIVE_ROUTES.items()}
    need(node in lanes_by_node)
    lane = lanes_by_node[node]
    normal_stop = lane == "normal-stop"
    need(
        all(
            type(value) is str and _GITHUB_NUMBER.fullmatch(value) is not None
            for value in (github_run_id, github_run_attempt)
        )
    )
    root = attachment / _NATIVE_ROOT
    need(
        attachment.is_dir()
        and not attachment.is_symlink()
        and {path.name for path in attachment.iterdir()}
        == {"ctcc-source.tar", _NATIVE_ROOT}
        and root.is_dir()
        and not root.is_symlink()
        and {path.name for path in root.iterdir()} == _NATIVE_FILES
    )
    raw = contract._read_archive(attachment / "ctcc-source.tar")
    archive_sha256 = contract.digest(raw)
    node_path = node.partition("::")[0]
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:") as stream:
        need(
            stream.pax_headers.get("comment") == commit
            and shared.archive_tree(stream) == tree
        )
        files = shared.archive_files(stream)
        manifest = _archive_member(stream, "MANIFEST.sha256", maximum=16 * 1024 * 1024)
    need(contract.digest(manifest) == manifest_sha256)
    reviewed = {
        node_path,
        "scripts/retained_pg_bootstrap_custody_v1.py",
        "tests/retained_custody_fresh_resource_v1.py",
        *topology.PG3_NATIVE_SOURCE_FILES,
    }
    if normal_stop or lane.startswith("stop-"):
        reviewed.update(topology.PG3_NATIVE_STOP_SOURCE_FILES)
    if lane in native_protocol.FAULT_EXPECTED:
        reviewed.update(
            {
                native_protocol.SELECTOR,
                "tests/native_pg3_fault_driver_v1.py",
                "tests/native_pg3_stop_faults_v1.py"
                if lane.startswith("stop-")
                else "tests/native_pg3_migration_faults_v1.py",
            }
        )
    manifest_lines = manifest.splitlines()
    need(reviewed <= files.keys())
    for name in reviewed:
        entry = f"{files[name]['sha256']}  {name}".encode("ascii")
        need(manifest_lines.count(entry) == 1)

    identity_raw = contract._read(root, "identity.json", 16 * 1024)
    identity = read_evidence_json(identity_raw)
    junit_raw = contract._read(root, "junit.xml", 256 * 1024)
    stock_raw = contract._read(root, "fresh-custody.json", 16 * 1024)
    expected = {
        "schema": _NATIVE_SCHEMA,
        "commit": commit,
        "tree": tree,
        "archive_sha256": archive_sha256,
        "manifest_sha256": manifest_sha256,
        "github_run_id": github_run_id,
        "github_run_attempt": github_run_attempt,
        "nodeid": node,
        "pytest_exitstatus": 0,
        "junit_sha256": contract.digest(junit_raw),
        "fresh_custody_sha256": contract.digest(stock_raw),
        "python_elf_sha256": _PYTHON_ELF,
        "vendor_tree_sha256": _VENDOR_TREE,
        "execution_authority": False,
    }
    need(
        type(identity) is dict and identity_raw == contract.canonical(expected) + b"\n"
    )
    stock = read_evidence_json(stock_raw)
    need(type(stock) is dict and stock_raw == contract.canonical(stock) + b"\n")
    if lane in native_protocol.FAULT_EXPECTED:
        native_protocol.verify_fault_receipt(stock, lane)
        migration = stock
    elif normal_stop:
        assert_fresh_stop_acceptance_data_v1(stock)
        migration = stock["fresh_migration"]
    else:
        need(set(stock) == _STOCK_FIELDS)
        assert_fresh_acceptance_data_v1(stock)
        need(stock["before_sha256"] != stock["after_sha256"])
        migration = stock
    native_worker.verify_junit(junit_raw, node=node)
    return (
        node,
        (
            archive_sha256,
            contract.digest(contract.canonical(files)),
            manifest_sha256,
            contract.migration_digest(files),
        ),
        {
            "name": attachment.name,
            "mode": "postgres-native",
            "index": 3,
            "github_run_id": github_run_id,
            "github_run_attempt": github_run_attempt,
            "identity_sha256": contract.digest(identity_raw),
            "junit_sha256": expected["junit_sha256"],
            "fresh_custody_sha256": expected["fresh_custody_sha256"],
            "fixture_system_identifier_sha256": migration["system_identifier_sha256"],
            "fixture_origin_sha256": migration["origin_sha256"],
            "selected_nodeid": node,
            "selected_cases": 1,
            "passed_cases": 1,
            "skipped_cases": 0,
            "component_validation": "PASS",
        },
    )


def verify_union(
    artifacts,
    *,
    commit,
    tree,
    manifest_sha256,
    github_run_id=None,
    github_run_attempt=None,
):
    need = contract._need
    need(
        artifacts.is_dir()
        and not artifacts.is_symlink()
        and type(commit) is str
        and contract._GIT.fullmatch(commit) is not None
    )
    docker_pg3 = artifacts / f"ctcc-linux-postgres-3-{commit}"
    need(docker_pg3.is_dir() and not docker_pg3.is_symlink())
    source = {"commit": commit, "tree": tree, "manifest_sha256": manifest_sha256}
    native_nodes = _native_nodes(docker_pg3 / "ctcc-source.tar", **source)

    def verify_native(attachment, node):
        return _native_component(
            attachment,
            github_run_id=github_run_id,
            github_run_attempt=github_run_attempt,
            node=node,
            **source,
        )

    return verify_versioned_union(
        HermeticProfileV1.CURRENT0058,
        artifacts,
        **source,
        native_nodes=native_nodes,
        verify_native=verify_native if native_nodes else None,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--tree", required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    contract._need(
        not args.manifest.is_symlink()
        and args.manifest.is_file()
        and 0 < args.manifest.stat().st_size <= 16 * 1024 * 1024
    )
    contract._need(
        not args.output.exists()
        and not args.output.is_symlink()
        and not args.output.parent.is_symlink()
        and args.output.parent.is_dir()
    )
    result = verify_union(
        args.artifacts,
        commit=args.commit,
        tree=args.tree,
        manifest_sha256=contract.digest(args.manifest.read_bytes()),
        github_run_id=os.environ.get("GITHUB_RUN_ID"),
        github_run_attempt=os.environ.get("GITHUB_RUN_ATTEMPT"),
    )
    with args.output.open("xb") as stream:
        stream.write(contract.canonical(result))
        stream.flush()
        os.fsync(stream.fileno())
    contract._need(args.output.read_bytes() == contract.canonical(result))
    print(
        json.dumps(
            {
                key: result[key]
                for key in (
                    "commit",
                    "tree",
                    "full_collected_cases",
                    "selected_cases",
                    "passed_cases",
                    "skipped_cases",
                    "hermetic_regression",
                )
            }
        )
    )


if __name__ == "__main__":
    main()
