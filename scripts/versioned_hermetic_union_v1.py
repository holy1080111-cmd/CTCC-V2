"""Closed-profile source/JUnit/collection union without borrowing old results."""

from __future__ import annotations

from scripts import verify_final_hermetic as shared
from scripts.evidence_json import read_evidence_json
from scripts.native_validation import prepare_pg3_fresh_native_v1 as native_protocol
from scripts.verify_current0055_linux_union import (
    _archive_identity,
    _selected_passed_cases,
)
from scripts.versioned_hermetic_engine_v1 import HermeticProfileV1, contract_for


def specs_for(contract, commit):
    return (
        *(
            ("postgres", index, f"ctcc-linux-postgres-{index}-{commit}")
            for index in range(contract.collection.POSTGRES_COMPONENT_COUNT)
        ),
        *(
            ("shard", index, f"ctcc-linux-shard-{index}-{commit}")
            for index in range(contract.collection.SHARD_COUNT)
        ),
    )


def verify_union(
    profile,
    artifacts,
    *,
    commit,
    tree,
    manifest_sha256,
    native_nodes=(),
    verify_native=None,
):
    contract = contract_for(profile)
    need = contract._need
    need(
        type(commit) is type(tree) is type(manifest_sha256) is str
        and contract._GIT.fullmatch(commit) is not None
        and contract._GIT.fullmatch(tree) is not None
        and contract._SHA.fullmatch(manifest_sha256) is not None
    )
    need(artifacts.is_dir() and not artifacts.is_symlink())
    specs = specs_for(contract, commit)
    expected_names = {name for _, _, name in specs}
    need(type(native_nodes) is tuple)
    native_specs = ()
    selection_options = {}
    if profile is HermeticProfileV1.CURRENT0058:
        supported = contract.collection.PG3_NATIVE_NODES
        need(native_nodes in ((), supported[:1], supported[:2], supported))
        selection_options = {"native_nodes": native_nodes}
        by_node = {node: lane for lane, node in contract.collection.PG3_NATIVE_SLOTS}
        native_specs = tuple(
            (node, native_protocol.native_artifact_name(by_node[node], commit))
            for node in native_nodes
        )
    else:
        need(not native_nodes)
    need(callable(verify_native) if native_specs else verify_native is None)
    expected_names.update(name for _, name in native_specs)
    children = list(artifacts.iterdir())
    need(
        {path.name for path in children} == expected_names
        and all(path.is_dir() and not path.is_symlink() for path in children)
    )
    required_cases = contract.required_cases("full", None, **selection_options)
    required = set(required_cases)
    need(bool(required) and len(required) == len(required_cases))
    full, common, selected_union, runs, components = None, None, set(), set(), []
    counts = {case: 0 for case in required}
    actual_profile = None
    extra_summary = {}
    docker_pg3 = None
    for mode, index, name in specs:
        attachment = artifacts / name
        root, archive = attachment / "ctcc-validation", attachment / "ctcc-source.tar"
        verified = contract.verify_component(
            root,
            archive,
            commit=commit,
            tree=tree,
            manifest_sha256=manifest_sha256,
            **selection_options,
        )
        need(
            type(verified) is dict
            and set(verified)
            == {
                "identity",
                "full_nodeids",
                "selected_nodeids",
                "historical0056",
                contract.PROFILE_RESULT_KEY,
                *contract.EXTRA_RESULT_KEYS,
            }
        )
        identity, nodes, selected = (
            verified["identity"],
            verified["full_nodeids"],
            verified["selected_nodeids"],
        )
        extras = contract.union_extras(verified, mode, index)
        need(type(extras) is dict and not extra_summary.keys() & extras.keys())
        extra_summary.update(extras)
        need(identity == read_evidence_json(contract._read(root, "identity.json")))
        need(
            identity["suite"] == mode
            and identity["shard_index"] == (index if mode == "shard" else None)
            and identity["postgres_component_index"]
            == (index if mode == "postgres" else None)
        )
        need(
            identity["runner_contract"] == contract.RUNNER_CONTRACT
            and identity["source_contract_head"] == contract.HEAD
            and identity["run_id"] not in runs
        )
        runs.add(identity["run_id"])
        pin, files = _archive_identity(archive, commit=commit, tree=tree)
        mapping = contract._read(root, "source-files.json")
        need(
            pin == identity["archive_sha256"]
            and read_evidence_json(mapping) == files
            and contract.digest(mapping) == identity["source_files_sha256"]
        )
        need(
            files["MANIFEST.sha256"]["sha256"] == manifest_sha256
            and identity["migration"]["source_head"]
            == identity["migration"]["database_head"]
            == contract.HEAD
        )
        same = (
            pin,
            contract.digest(mapping),
            manifest_sha256,
            contract.migration_digest(files),
        )
        if common is None:
            common = same
        need(common == same)
        junit, selection_path = contract.component_report_paths(mode, index)
        report = shared.verify_pytest_report(
            root / junit,
            required_cases=contract.required_cases(mode, index, **selection_options),
            allow_unrelated_skips=mode != "postgres",
        )
        selection_raw = contract._read(root, selection_path)
        selection = contract.collection.verify_collection(
            selection_raw, mode=mode, index=index, report=report, **selection_options
        )
        shared.verify_selected_junit_nodes(
            root / junit, selected, expected_sha256=report["sha256"]
        )
        need(
            selection["full_nodeids"] == nodes
            and selection["selected_nodeids"] == selected
            and identity["tests"] == report
        )
        need(full is None or full == nodes)
        if full is None:
            full = nodes
        need(not selected_union.intersection(selected))
        selected_union.update(selected)
        for case, count in _selected_passed_cases(
            contract._read(root, junit), required
        ).items():
            counts[case] += count
        if mode == "postgres" and index == 2:
            measurements = verified[contract.PROFILE_RESULT_KEY]
            need(
                type(measurements) is list
                and len(measurements) == len(contract.g12.CASES)
            )
            actual_profile = {
                key: measurements[0][key] for key in contract.PROFILE_METADATA_KEYS
            }
        if mode == "postgres" and index == 3:
            docker_pg3 = selected
        components.append(
            {
                "name": name,
                "mode": mode,
                "index": index,
                "run_id": identity["run_id"],
                "identity_sha256": contract.digest(
                    contract._read(root, "identity.json")
                ),
                "junit_sha256": report["sha256"],
                "collection_sha256": contract.digest(selection_raw),
                "selected_cases": len(selected),
                "passed_cases": report["passed"],
                "skipped_cases": report["skipped"],
                "component_validation": "PASS",
            }
        )
    if native_specs:
        need(full is not None and common is not None and docker_pg3 is not None)
        postgres_paths = contract.collection.postgres_paths(3)
        pg3_roster = {
            nodeid for nodeid in full if nodeid.partition("::")[0] in postgres_paths
        }
        need(
            set(docker_pg3) | set(native_nodes) == pg3_roster
            and len(docker_pg3) + len(native_specs) == len(pg3_roster)
        )
        fixture_ids, fixture_origins = set(), set()
        for expected_node, native_name in native_specs:
            node, native_common, component = verify_native(
                artifacts / native_name, expected_node
            )
            need(
                node == expected_node
                and native_common == common
                and node not in selected_union
                and component["name"] == native_name
                and component["selected_nodeid"] == node
                and all(
                    type(component[key]) is int and component[key] == wanted
                    for key, wanted in (
                        ("selected_cases", 1),
                        ("passed_cases", 1),
                        ("skipped_cases", 0),
                    )
                )
            )
            for key, seen in (
                ("fixture_system_identifier_sha256", fixture_ids),
                ("fixture_origin_sha256", fixture_origins),
            ):
                value = component[key]
                need(
                    type(value) is str
                    and contract._SHA.fullmatch(value) is not None
                    and value not in seen
                )
                seen.add(value)
            path, _, name = node.partition("::")
            case = path.removesuffix(".py").replace("/", "."), name
            need(case in counts and counts[case] == 0)
            counts[case] += 1
            selected_union.add(node)
            components.append(component)
        extra_summary["postgres_component_3_cases"] = len(pg3_roster)
        extra_summary["native_postgres_component_count"] = len(native_specs)
    need(
        full is not None
        and common is not None
        and selected_union == set(full)
        and len(selected_union) == len(full)
        and all(count == 1 for count in counts.values())
    )
    need(
        actual_profile is not None and actual_profile["database_head"] == contract.HEAD
    )
    return {
        "schema": f"ctcc.current{contract.HEAD}.linux_hermetic_union.v1",
        "source_contract_head": contract.HEAD,
        "runner_contract": contract.RUNNER_CONTRACT,
        "commit": commit,
        "tree": tree,
        "manifest_sha256": manifest_sha256,
        "archive_sha256": common[0],
        "source_files_sha256": common[1],
        "migration_sha256": common[3],
        "full_collection_sha256": contract.collection.collection_digest(full),
        "full_collected_cases": len(full),
        "selected_cases": len(selected_union),
        "passed_cases": sum(row["passed_cases"] for row in components),
        "skipped_cases": sum(row["skipped_cases"] for row in components),
        f"required_current{int(contract.HEAD)}_cases": len(counts),
        "postgres_component_count": contract.collection.POSTGRES_COMPONENT_COUNT,
        "shard_count": contract.collection.SHARD_COUNT,
        contract.PROFILE_RESULT_KEY: actual_profile,
        "components": components,
        "hermetic_regression": "PASS",
        "execution_authority": False,
        "trading_acceptance": False,
    } | extra_summary
