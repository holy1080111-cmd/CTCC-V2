"""Synthetic thirteen-component join; component DB/runtime proof is mocked out."""

from __future__ import annotations

import io
import json
import tarfile
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest

from scripts import current0058_full_hermetic_contract_v1 as contract
from scripts import paper58_catalog_reference_v1 as paper58
from scripts import verify_current0058_linux_union as current
from scripts import versioned_hermetic_engine_v1 as engine
from scripts import versioned_hermetic_union_v1 as union
from scripts.native_validation import run_pg3_fresh_native_v1 as native_worker

COMMIT, TREE, MANIFEST, ARCHIVE = "a" * 40, "b" * 40, "c" * 64, "d" * 64


def _native_junit(node):
    source, name = node.split("::", 1)
    xml = ET.Element("testsuites", name="pytest tests")
    suite = ET.SubElement(
        xml,
        "testsuite",
        name="pytest",
        tests="1",
        errors="0",
        failures="0",
        skipped="0",
        time="0.1",
        timestamp="2026-11-27T00:00:00",
        hostname=native_worker.LAB_HOST,
    )
    ET.SubElement(
        suite,
        "testcase",
        classname=source.removesuffix(".py").replace("/", "."),
        name=name,
        time="0.1",
    )
    return ET.tostring(xml)


@pytest.mark.parametrize("normal_stop", [False, True])
def test_native_worker_rejects_other_case_junit(normal_stop):
    node = native_worker.STOP_NODE if normal_stop else native_worker.NODE
    raw = _native_junit(node)
    native_worker.verify_junit(raw, normal_stop=normal_stop)
    with pytest.raises(native_worker.NativeComponentRefused):
        native_worker.verify_junit(raw, normal_stop=not normal_stop)


def _json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(contract.canonical(value))


def _junit(path, nodes):
    document = ET.Element("testsuites")
    suite = ET.SubElement(
        document,
        "testsuite",
        tests=str(len(nodes)),
        failures="0",
        errors="0",
        skipped="0",
    )
    for node in nodes:
        source, name = node.split("::", 1)
        ET.SubElement(
            suite,
            "testcase",
            classname=source.removesuffix(".py").replace("/", "."),
            name=name,
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(ET.tostring(document))


@pytest.fixture
def components(tmp_path, monkeypatch, request):
    native_nodes = contract.collection.PG3_NATIVE_NODES[: getattr(request, "param", 0)]
    source = Path(__file__).resolve().parents[2]
    files = {
        path.relative_to(source).as_posix(): {
            "sha256": contract.digest(path.read_bytes()),
            "size": path.stat().st_size,
        }
        for path in (source / "migrations").rglob("*.py")
    }
    files["MANIFEST.sha256"] = {"sha256": MANIFEST}
    mapping = contract.canonical(files)
    full = [
        module.replace(".", "/") + ".py::" + name
        for module, name in contract.REQUIRED_CASES
    ]
    for shard in range(8):
        ordinal = 0
        while True:
            path = f"tests/unit/test_DECLARED_SYNTHETIC_UNION_{ordinal}.py"
            if contract.collection.previous.module_shard(path) == shard:
                full.append(path + "::test_synthetic_join_only")
                break
            ordinal += 1
    assert len(full) == len(set(full))
    records, roots = {}, []
    for serial, (mode, index, name) in enumerate(union.specs_for(contract, COMMIT)):
        root = tmp_path / name / "ctcc-validation"
        root.mkdir(parents=True)
        (root.parent / "ctcc-source.tar").write_bytes(
            b"DECLARED_SYNTHETIC_ARCHIVE_JOIN_ONLY"
        )
        (root / "source-files.json").write_bytes(mapping)
        selected = [
            node
            for node in full
            if contract.collection.selected_for(
                mode, index, node, native_nodes=native_nodes
            )
        ]
        assert selected
        junit, collection_path = contract.component_report_paths(mode, index)
        _junit(root / junit, selected)
        _json(
            root / collection_path,
            contract.collection._record(mode, index, full, selected, selected, 0),
        )
        report = union.shared.verify_pytest_report(
            root / junit,
            required_cases=contract.required_cases(
                mode, index, native_nodes=native_nodes
            ),
            allow_unrelated_skips=mode != "postgres",
        )
        identity = {
            "suite": mode,
            "shard_index": index if mode == "shard" else None,
            "postgres_component_index": index if mode == "postgres" else None,
            "runner_contract": contract.RUNNER_CONTRACT,
            "source_contract_head": "0058",
            "run_id": f"{serial:012x}",
            "archive_sha256": ARCHIVE,
            "source_files_sha256": contract.digest(mapping),
            "migration": {"source_head": "0058", "database_head": "0058"},
            "tests": report,
        }
        _json(root / "identity.json", identity)
        fake_observation = {
            "database_head": "0058",
            "cluster_system_identifier_sha256": "1" * 64,
            "inherited_native_definitions_sha256": "2" * 64,
            "g12_definitions_sha256": "3" * 64,
            "native_closure_body_sha256": "4" * 64,
            "native_protective_flat_body_sha256": "5" * 64,
            "native_protective_indexes_sha256": "6" * 64,
            "actual_protective_catalog_sha256": "7" * 64,
            "native_submission_body_sha256": "8" * 64,
        }
        reference_source = {"source_head": "0058", "DECLARED_SYNTHETIC_JOIN_ONLY": True}
        reference_values = [
            {
                "source": reference_source,
                "reference": label,
                "database_head": "0017",
                "normalized_catalog_sha256": "9" * 64,
                "source17_prefix_sha256": "a" * 64,
                "raw_catalog_sha256": str(number + 1) * 64,
                "physical": {
                    "database": "synthetic_database_" + str(number),
                    "database_oid": 20000 + number,
                    "owner": "synthetic_owner_" + str(number),
                    "owner_oid": 21000 + number,
                    "marker_relation_oid": 22000 + number,
                    "server_version_num": "170011",
                    "cluster_system_identifier_sha256": "b" * 64,
                },
            }
            for number, label in enumerate(contract.references17.LABELS)
        ]
        paper_source = {
            "source_head": "0058",
            "source58_scope_sha256": "c" * 64,
            "DECLARED_SYNTHETIC_JOIN_ONLY": True,
        }
        paper_values = [
            {
                **{
                    key: value[key]
                    for key in (
                        "reference",
                        "raw_catalog_sha256",
                        "normalized_catalog_sha256",
                        "physical",
                    )
                },
                "source": paper_source,
                "reference": paper58.LABELS[index],
                "database_head": "0058",
                "source58_scope_sha256": "c" * 64,
            }
            for index, value in enumerate(reference_values)
        ]
        records[root] = {
            "identity": identity,
            "full_nodeids": full,
            "selected_nodeids": selected,
            "historical0056": {"DECLARED_SYNTHETIC_JOIN_ONLY": True}
            if contract.requires_historical(mode, index)
            else None,
            "historical0057": {
                "source_head": "0058",
                "database_head": "0057",
                "source": {"source_head": "0058", "database_head": "0057"},
                "startup_admission": False,
                "execution_authority": False,
                "admission": "DENY",
            }
            if contract.requires_g12(mode, index)
            else None,
            "actual0058_g12_custody": {
                "database_head": "0058",
                "source": {"source_head": "0058"},
                "execution_authority": False,
                "trading_acceptance": False,
            }
            if contract.requires_g12(mode, index)
            else None,
            "actual0058_profiles": [dict(fake_observation)]
            if contract.requires_g12(mode, index)
            else [],
            "retained0017_reference_pair": contract.references17.verify_pair_values(
                reference_values, source=reference_source
            )
            if contract.requires_reference_pair17(mode, index)
            else None,
            "paper58_reference_pair": paper58.verify_pair_values(
                paper_values, source=paper_source
            )
            if contract.requires_paper58_reference(mode, index)
            else None,
        }
        roots.append(root)
    monkeypatch.setattr(
        contract, "verify_component", lambda root, *_args, **_kw: records[root]
    )
    monkeypatch.setattr(
        union, "_archive_identity", lambda *_args, **_kw: (ARCHIVE, files)
    )
    return tmp_path, roots, records, full


def _verify(path):
    return union.verify_union(
        engine.HermeticProfileV1.CURRENT0058,
        path,
        commit=COMMIT,
        tree=TREE,
        manifest_sha256=MANIFEST,
    )


def test_synthetic_join_counts_its_own_thirteen_reports_without_borrowing56(components):
    path, _, _, full = components
    result = _verify(path)
    assert (
        result["full_collected_cases"]
        == result["selected_cases"]
        == result["passed_cases"]
        == len(full)
    )
    assert (
        result["source_contract_head"]
        == result["actual0058_profiles"]["database_head"]
        == "0058"
    )
    assert result["postgres_component_count"] == 5 and result["shard_count"] == 8
    assert result["execution_authority"] is result["trading_acceptance"] is False
    assert result["retained0017_reference_pair"]["database_head"] == "0017"
    assert result["retained0017_reference_pair"]["reference_seal_installed"] is False
    assert result["paper58_reference_pair"]["database_head"] == "0058"
    assert result["paper58_reference_pair"]["schema_admission"] is False
    assert result["paper58_reference_pair"]["startup_admission"] is False


@pytest.mark.parametrize(
    "change",
    [
        "missing",
        "duplicate_run",
        "wrong_head",
        "wrong_db_head",
        "missing_actual57",
        "missing_historical57",
        "missing_reference_pair17",
        "different_reference_catalog17",
        "missing_paper58_pair",
        "different_paper58_catalog",
        "extra_component",
        "changed_collection",
        "changed_source_map",
    ],
)
def test_union_denies_missing_mixed_duplicated_or_relabelled_components(
    components, change
):
    path, roots, records, full = components
    root = roots[2]
    record = records[root]
    if change == "missing":
        roots[-1].parent.rename(path / "unexpected_component")
    elif change == "extra_component":
        (path / "EXTRA_DECLARED_SYNTHETIC_COMPONENT").mkdir()
    elif change == "duplicate_run":
        record["identity"]["run_id"] = records[roots[0]]["identity"]["run_id"]
        _json(root / "identity.json", record["identity"])
    elif change == "wrong_head":
        record["identity"]["source_contract_head"] = "0056"
        _json(root / "identity.json", record["identity"])
    elif change == "wrong_db_head":
        record["identity"]["migration"]["database_head"] = "0056"
        _json(root / "identity.json", record["identity"])
    elif change == "missing_actual57":
        record["actual0058_profiles"] = []
    elif change == "missing_historical57":
        record["historical0057"] = None
    elif change == "missing_reference_pair17":
        records[roots[3]]["retained0017_reference_pair"] = None
    elif change == "different_reference_catalog17":
        records[roots[3]]["retained0017_reference_pair"]["references"][1][
            "normalized_catalog_sha256"
        ] = "f" * 64
    elif change == "missing_paper58_pair":
        records[roots[0]]["paper58_reference_pair"] = None
    elif change == "different_paper58_catalog":
        records[roots[0]]["paper58_reference_pair"]["references"][1][
            "normalized_catalog_sha256"
        ] = "f" * 64
    elif change == "changed_collection":
        _, name = contract.component_report_paths("postgres", 2)
        raw = json.loads((root / name).read_bytes())
        raw["full_nodeids"] = list(reversed(full))
        _json(root / name, raw)
    else:
        (root / "source-files.json").write_bytes(b"{}")
    with pytest.raises(ValueError):
        _verify(path)


def test_union_requires_each_reviewed_case_in_executed_junit_even_if_full_nodes_look_complete(
    components, monkeypatch
):
    path, _, _, _ = components
    monkeypatch.setattr(
        contract,
        "REQUIRED_CASES",
        (
            *contract.REQUIRED_CASES,
            ("tests.unit.test_missing_source_case", "test_missing"),
        ),
    )
    with pytest.raises(ValueError):
        _verify(path)


@pytest.mark.parametrize(
    ("components", "case"),
    [
        (1, "pass"),
        (2, "pass"),
        (2, "missing-stop"),
        (2, "swapped-stop"),
        (2, "foreign"),
        (2, "wrong-source"),
        (2, "docker-collision"),
        (2, "reused-system"),
        (2, "reused-origin"),
    ],
    indirect=["components"],
)
def test_pg3_native_cases_are_required_and_counted_exactly_once(components, case):
    path, roots, records, full = components
    native_nodes = tuple(
        node
        for node in contract.collection.PG3_NATIVE_NODES
        if node not in records[roots[3]]["selected_nodeids"]
    )
    names = {
        current._NATIVE_NODE: f"ctcc-linux-native-pg3-{COMMIT}",
        current._NATIVE_STOP_NODE: f"ctcc-linux-native-pg3-stop-{COMMIT}",
    }
    for node in native_nodes:
        if node != current._NATIVE_STOP_NODE or case != "missing-stop":
            (path / names[node]).mkdir()
    if case == "docker-collision":
        records[roots[3]]["selected_nodeids"].append(current._NATIVE_STOP_NODE)
    mapping = (roots[3] / "source-files.json").read_bytes()
    files = json.loads(mapping)
    common = (
        ARCHIVE,
        contract.digest(mapping),
        MANIFEST,
        contract.migration_digest(files),
    )

    def verify_native(attachment, expected_node):
        native_name = names[expected_node]
        assert attachment == path / native_name
        node = expected_node
        is_stop = node == current._NATIVE_STOP_NODE
        native_common = common
        if is_stop:
            if case == "swapped-stop":
                node = current._NATIVE_NODE
            elif case == "foreign":
                node += "_foreign"
            elif case == "wrong-source":
                native_common = "e" * 64, *common[1:]
        return (
            node,
            native_common,
            {
                "name": native_name,
                "selected_nodeid": node,
                "passed_cases": 1,
                "skipped_cases": 0,
                "selected_cases": 1,
                "fixture_system_identifier_sha256": (
                    "2" if is_stop and case != "reused-system" else "1"
                )
                * 64,
                "fixture_origin_sha256": (
                    "4" if is_stop and case != "reused-origin" else "3"
                )
                * 64,
            },
        )

    def verify():
        return union.verify_union(
            engine.HermeticProfileV1.CURRENT0058,
            path,
            commit=COMMIT,
            tree=TREE,
            manifest_sha256=MANIFEST,
            native_nodes=native_nodes,
            verify_native=verify_native,
        )

    if case != "pass":
        with pytest.raises(ValueError):
            verify()
        return
    result = verify()
    assert result["selected_cases"] == result["passed_cases"] == len(full)
    assert result["native_postgres_component_count"] == len(native_nodes)
    assert result["postgres_component_3_cases"] == len(
        records[roots[3]]["selected_nodeids"]
    ) + len(native_nodes)
    assert len(result["components"]) == 13 + len(native_nodes)


def _subject_tar(path, entries):
    with tarfile.open(path, "w", pax_headers={"comment": COMMIT}) as archive:
        for name, raw in entries.items():
            member = tarfile.TarInfo(name)
            member.size = len(raw)
            archive.addfile(member, io.BytesIO(raw))
    with tarfile.open(path, "r:") as archive:
        return current.shared.archive_tree(archive)


@pytest.mark.parametrize(
    "markers",
    [
        frozenset(),
        frozenset({"workflow", "selector", "files"}),
        frozenset({"workflow"}),
        frozenset({"selector"}),
        frozenset({"files"}),
        frozenset({"workflow", "files"}),
        frozenset({"workflow", "selector", "files", "stop", "stop-files"}),
        frozenset({"workflow", "selector", "files", "stop"}),
    ],
)
def test_native_topology_is_bound_to_all_reviewed_source_markers(
    tmp_path, monkeypatch, markers
):
    manifest = b"declared synthetic archive manifest\n"
    entries = {
        "MANIFEST.sha256": manifest,
        "scripts/current0058_collection_v1.py": (
            f"PG3_NATIVE_NODE = {current._NATIVE_NODE!r}\n".encode()
            if "selector" in markers
            else b"DECLARED_SYNTHETIC_LEGACY = True\n"
        ),
        ".github/workflows/ctcc-v2-ci.yml": (
            b"jobs:\n  linux-postgres-native:\n"
            if "workflow" in markers
            else b"jobs: {}\n"
        ),
    }
    if "files" in markers:
        entries.update(
            {
                name: b"declared synthetic helper\n"
                for name in current.topology.PG3_NATIVE_SOURCE_FILES
            }
        )
    if "stop" in markers:
        entries["scripts/current0058_collection_v1.py"] += (
            f"PG3_NATIVE_STOP_NODE = {current._NATIVE_STOP_NODE!r}\n".encode()
        )
    if "stop-files" in markers:
        entries.update(
            {
                name: b"# synthetic Stop member\n"
                for name in current.topology.PG3_NATIVE_STOP_SOURCE_FILES
            }
        )
    archive = tmp_path / "source.tar"
    tree = _subject_tar(archive, entries)
    monkeypatch.setattr(
        current.topology,
        "profile",
        lambda *_args, **_kwargs: {
            "source_head": "0058",
            "postgres_native_pg3": "files" in markers,
            "postgres_native_pg3_lanes": (
                ["migration", "normal-stop"]
                if "stop" in markers
                else ["migration"]
                if "files" in markers
                else []
            ),
        },
    )
    source = {
        "commit": COMMIT,
        "tree": tree,
        "manifest_sha256": contract.digest(manifest),
    }
    if not markers:
        assert current._native_nodes(archive, **source) == ()
    elif markers == {"workflow", "selector", "files"}:
        assert current._native_nodes(archive, **source) == (current._NATIVE_NODE,)
    elif markers == {"workflow", "selector", "files", "stop", "stop-files"}:
        assert current._native_nodes(archive, **source) == (
            current._NATIVE_NODE,
            current._NATIVE_STOP_NODE,
        )
    else:
        with pytest.raises(ValueError):
            current._native_nodes(archive, **source)


@pytest.fixture(params=[False, True], ids=["migration", "normal-stop"])
def native_attachment(tmp_path, monkeypatch, request):
    normal_stop = request.param
    node = current._NATIVE_STOP_NODE if normal_stop else current._NATIVE_NODE
    kind = "pg3-stop" if normal_stop else "pg3"
    root = tmp_path / f"ctcc-linux-native-{kind}-{COMMIT}"
    output = root / "ctcc-native-validation"
    output.mkdir(parents=True)
    (output / "junit.xml").write_bytes(_native_junit(node))
    reviewed = {
        node.partition("::")[0],
        "scripts/retained_pg_bootstrap_custody_v1.py",
        "tests/retained_custody_fresh_resource_v1.py",
        *current.topology.PG3_NATIVE_SOURCE_FILES,
    }
    if normal_stop:
        reviewed.update(current.topology.PG3_NATIVE_STOP_SOURCE_FILES)
    entries = {
        path: f"# synthetic native archive member {path}\n".encode("ascii")
        for path in sorted(reviewed)
    }
    manifest = "".join(
        f"{contract.digest(raw)}  {path}\n" for path, raw in entries.items()
    ).encode("ascii")
    archive = root / "ctcc-source.tar"
    tree = _subject_tar(archive, {"MANIFEST.sha256": manifest, **entries})
    stock = {
        "schema": "ctcc.retained_pg.fresh_acceptance_result.v1",
        "status": "FRESH_CANONICAL17_COLD_TO_STOPPED0055_VERIFIED",
        "origin": "fresh_canonical17_cold_fixture",
        "database_head": "0055",
        "row_encoding": "ctcc.owner.retained_row_sql_null_bitmap.v2",
        "exchange_flat": None,
        "independent_readbacks": 2,
        "commit_attempts": 1,
        "preserved_pg_inputs_read": 0,
        "control_revision": 0,
        "migration_performed": True,
        "source17_bootstrap_catalog_verified": True,
        "rehearsal_rolled_back_verified": True,
        "cold_source_unchanged_verified": True,
        "distinct_working_copy_verified": True,
        "owned_server_fast_shutdown_verified": True,
        "emergency_stop": True,
        "restart_latch_required": True,
        "armed": False,
        "preserved_backup_lineage_verified": False,
        "schema_upgrade_authorized": False,
        "account_complete": False,
        "execution_authority": False,
        "cold_manifest_sha256": "1" * 64,
        "origin_sha256": "2" * 64,
        "system_identifier_sha256": "3" * 64,
        "before_sha256": "4" * 64,
        "after_sha256": "5" * 64,
    }
    if normal_stop:
        stock = {
            "schema": "ctcc.retained_pg.fresh_stopped0055_negative_acceptance_result.v1",
            "status": "FRESH_CANONICAL17_TO_STOPPED0055_NORMAL_NEGATIVE_STOP_VERIFIED",
            "origin": "fresh_stopped0055_negative_stop_fixture",
            "stopped_source_unchanged_verified": True,
            "distinct_working_copy_verified": True,
            "owned_server_fast_shutdown_verified": True,
            "commit_attempts": 1,
            "preserved_pg_inputs_read": 0,
            "execution_authority": False,
            "stopped_fixture_inventory_sha256": "6" * 64,
            "fresh_migration": stock,
            "normal_stop": {
                "schema": "ctcc.retained0055.negative_stop_reassertion.v1",
                "status": "COMMITTED_NEGATIVE_STOP_READBACK_VERIFIED",
                "database_head": "0055",
                "control_revision": 1,
                "armed": False,
                "emergency_stop": True,
                "restart_latch_required": True,
                "independent_readbacks": 2,
                "old_rows_preserved_except_declared_control_delta": True,
                "new_journal_rows": 1,
                "schema_upgrade_authorized": False,
                "full_schema0055_verified": False,
                "human_arm_or_clear_authorization": False,
                "exchange_flat": None,
                "account_complete": False,
                "execution_authority": False,
                "verified_journal_uuid_utc": True,
                "same_scope_reapplication_refused": True,
                "operation_id": "c9094cf9-c8f8-4c51-b7d1-c4d70ce80b56",
                "before_snapshot_sha256": "7" * 64,
                "after_snapshot_sha256": "8" * 64,
            },
        }
    stock_raw = contract.canonical(stock) + b"\n"
    (output / "fresh-custody.json").write_bytes(stock_raw)
    identity = {
        "schema": "ctcc.current0058.pg3_native_component.v1",
        "commit": COMMIT,
        "tree": tree,
        "archive_sha256": contract.digest(archive.read_bytes()),
        "manifest_sha256": contract.digest(manifest),
        "github_run_id": "123",
        "github_run_attempt": "2",
        "nodeid": node,
        "pytest_exitstatus": 0,
        "junit_sha256": contract.digest((output / "junit.xml").read_bytes()),
        "fresh_custody_sha256": contract.digest(stock_raw),
        "python_elf_sha256": current._PYTHON_ELF,
        "vendor_tree_sha256": current._VENDOR_TREE,
        "execution_authority": False,
    }
    monkeypatch.setattr(contract, "migration_digest", lambda _files: "4" * 64)
    return root, output, identity, stock, node


@pytest.mark.parametrize(
    "change",
    [
        "pass",
        "old-attempt",
        "wrong-run",
        "no-trusted-run",
        "wrong-vendor",
        "wrong-python",
        "wrong-tree",
        "boolean-exit",
        "changed-stock-rehashed",
        "other-junit-rehashed",
        "skipped-rehashed",
        "extra-file",
    ],
)
def test_native_singleton_verifies_raw_junit_stock_source_and_attempt(
    native_attachment, change
):
    root, output, identity, stock, node = native_attachment
    tree = identity["tree"]
    if change == "old-attempt":
        identity["github_run_attempt"] = "1"
    elif change == "wrong-run":
        identity["github_run_id"] = "321"
    elif change == "wrong-vendor":
        identity["vendor_tree_sha256"] = "0" * 64
    elif change == "wrong-python":
        identity["python_elf_sha256"] = "0" * 64
    elif change == "wrong-tree":
        tree = "0" * 40
    elif change == "boolean-exit":
        identity["pytest_exitstatus"] = False
    elif change == "changed-stock-rehashed":
        stock.get("normal_stop", stock)["independent_readbacks"] = 1
        stock_raw = contract.canonical(stock) + b"\n"
        (output / "fresh-custody.json").write_bytes(stock_raw)
        identity["fresh_custody_sha256"] = contract.digest(stock_raw)
    elif change == "other-junit-rehashed":
        foreign = (
            current._NATIVE_NODE
            if node == current._NATIVE_STOP_NODE
            else current._NATIVE_STOP_NODE
        )
        (output / "junit.xml").write_bytes(_native_junit(foreign))
    elif change == "skipped-rehashed":
        path = output / "junit.xml"
        junit = ET.fromstring(path.read_bytes())
        junit[0].set("skipped", "1")
        ET.SubElement(junit[0][0], "skipped")
        path.write_bytes(ET.tostring(junit))
    elif change == "extra-file":
        (output / "unexpected.txt").write_text(
            "declared synthetic extra", encoding="ascii"
        )
    identity["junit_sha256"] = contract.digest((output / "junit.xml").read_bytes())
    (output / "identity.json").write_bytes(contract.canonical(identity) + b"\n")

    def verify():
        return current._native_component(
            root,
            commit=COMMIT,
            tree=tree,
            manifest_sha256=identity["manifest_sha256"],
            github_run_id=None if change == "no-trusted-run" else "123",
            github_run_attempt="2",
            node=node,
        )

    if change == "pass":
        nodeid, _, component = verify()
        assert nodeid == node
        assert (
            component["selected_cases"],
            component["passed_cases"],
            component["skipped_cases"],
        ) == (1, 1, 0)
    else:
        with pytest.raises(ValueError):
            verify()
