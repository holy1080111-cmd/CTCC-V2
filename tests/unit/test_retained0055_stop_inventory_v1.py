"""Synthetic DB0055 revision-1 evidence, without filesystem or database access."""

import json
from copy import deepcopy

import pytest

from scripts import retained0055_stop_inventory_v1 as inventory
from scripts import retained_pg_bootstrap_custody_v1 as custody
from scripts.retained0055_stop_inventory_v1 import verify_stopped0055_inventory_v1

_PREDECESSOR = "1" * 64
_SYSTEM = "2" * 64
_ARCHIVE = "3" * 64
_BEFORE = "4" * 64
_AFTER = "5" * 64
_ELIGIBILITY = "6" * 64


def _receipt(wrapper):
    return (json.dumps(wrapper, sort_keys=True, indent=2) + "\n").encode("ascii")


@pytest.fixture
def evidence():
    source = {
        "commit": "a" * 40,
        "tree": "b" * 40,
        "archive": _ARCHIVE,
        "manifest": "7" * 64,
    }
    result = {
        "schema": "ctcc.retained0055.negative_stop_reassertion.v1",
        "status": "COMMITTED_NEGATIVE_STOP_READBACK_VERIFIED",
        "operation_id": "00000000-0000-4000-8000-000000000001",
        "database_head": "0055",
        "control_revision": 1,
        "armed": False,
        "emergency_stop": True,
        "restart_latch_required": True,
        "independent_readbacks": 2,
        "before_snapshot_sha256": _BEFORE,
        "after_snapshot_sha256": _AFTER,
        "old_rows_preserved_except_declared_control_delta": True,
        "new_journal_rows": 1,
        "schema_upgrade_authorized": False,
        "full_schema0055_verified": False,
        "human_arm_or_clear_authorization": False,
        "exchange_flat": None,
        "account_complete": False,
        "execution_authority": False,
        "commit_attempts": 1,
        "distinct_working_copy_verified": True,
        "native_predecessor_acceptance_sha256": "8" * 64,
        "negative_eligibility_sha256": _ELIGIBILITY,
        "owned_server_fast_shutdown_verified": True,
        "stopped_inventory_sha256": _PREDECESSOR,
        "stopped_source_unchanged_verified": True,
    }
    wrapper = {
        "automatic_retry": False,
        "canonical_result": result,
        "execution_authority": False,
        "launch_sha256": "9" * 64,
        "negative_eligibility_sha256": _ELIGIBILITY,
        "returncode": 0,
        "scope_sha256": "a" * 64,
        "source": source,
        "stderr_sha256": custody._sha(b""),
        "stdin_sha256": "b" * 64,
        "stdout_sha256": custody._sha(custody._canonical(result) + b"\n"),
    }
    binding = {
        "schema": "ctcc.retained_pg.live_bootstrap_journal.v1",
        "operation_id": "00000000000040008000000000000001",
        "origin": "preserved_stopped0055_negative_stop",
        "origin_sha256": "c" * 64,
        "cold_manifest_sha256": _PREDECESSOR,
        "source_archive_sha256": _ARCHIVE,
        "system_identifier_sha256": _SYSTEM,
        "database_oid": 21,
        "owner_oid": 10,
        "execution_authority": False,
        "reviewed_snapshot_sha256": _BEFORE,
        "observed_provider_locator_sha256": "d" * 64,
        "maintenance_lock_profile_sha256": "e" * 64,
    }
    journals = []
    for step, phase in enumerate(
        ("ready", "claimed", "commit_attempted", "readback_only")
    ):
        entry = {**binding, "step": step, "phase": phase}
        journals.append(
            {"phase": phase, "sha256": custody._sha(custody._canonical(entry))}
        )
    marker = {
        "schema": "ctcc.retained_pg.stopped0055_negative_stop_launch.v1",
        "stopped_inventory_sha256": _PREDECESSOR,
        "negative_eligibility_sha256": _ELIGIBILITY,
        "reviewed_snapshot_sha256": _BEFORE,
        "source_archive_sha256": _ARCHIVE,
        "automatic_retry": False,
        "execution_authority": False,
    }
    entries = [
        {"path": "", "mode": 0o40700},
        {"path": "PG_VERSION", "mode": 0o100600, "size": 3, "sha256": "a" * 64},
        {"path": "global", "mode": 0o40700},
        {
            "path": "global/pg_control",
            "mode": 0o100600,
            "size": 8192,
            "sha256": "f" * 64,
        },
        {
            "path": "postgresql.auto.conf",
            "mode": 0o100600,
            "size": 3,
            "sha256": "b" * 64,
        },
    ]
    value = {
        "schema": "ctcc.retained_pg.stopped_0055_negative_stop_physical_inventory.v1",
        "database_head": "0055",
        "control_revision": 1,
        "after_snapshot_sha256": _AFTER,
        "native_acceptance_sha256": custody._sha(_receipt(wrapper)),
        "windows_launch_sha256": wrapper["launch_sha256"],
        "durable_launch_sha256": custody._sha(custody._canonical(marker)),
        "negative_eligibility_sha256": _ELIGIBILITY,
        "predecessor_inventory_sha256": _PREDECESSOR,
        "source_archive_sha256": _ARCHIVE,
        "system_identifier_sha256": _SYSTEM,
        "journal_sha256": journals,
        "pg_control_sha256": "f" * 64,
        "postgres_started": False,
        "execution_authority": False,
        "reopen_authority": False,
        "native_result": result,
        "private_parent_operation": binding,
        "source": source,
        "working_directory": (
            f"/test/ctcc-retained-stopped55-negative-stop-{'a' * 32}"
            f"/operations/ctcc-preserved-supervisor-{'b' * 32}"
            f"/runtime/operations/ctcc-stopped0055-readonly-{'c' * 32}/runtime/data"
        ),
        "stopped_directory_identity": [1, 2],
        "entries": entries,
        "regular_bytes": 8198,
    }
    return deepcopy(value), wrapper


def _verify(evidence, **overrides):
    value, wrapper = evidence
    raw = custody._canonical(value)
    receipt = _receipt(wrapper)
    pins = {
        "expected_sha256": custody._sha(raw),
        "predecessor_sha256": _PREDECESSOR,
        "acceptance_receipt": receipt,
        "acceptance_sha256": custody._sha(receipt),
        "database_oid": 21,
        "owner_oid": 10,
        "system_identifier_sha256": _SYSTEM,
    }
    pins.update(overrides)
    return verify_stopped0055_inventory_v1(raw, **pins)


def test_returns_stopped_tree_without_revision_zero_admission(evidence):
    value, (files, directories, children, origin) = _verify(evidence)
    assert value == evidence[0]
    assert files["global/pg_control"] == (8192, "f" * 64)
    assert directories == {"", "global"}
    assert children["global"] == {"pg_control"}
    assert origin == custody._sha(
        value["schema"].encode("ascii") + b"\0" + custody._canonical(value)
    )


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("expected_sha256", "0" * 64),
        ("predecessor_sha256", "0" * 64),
        ("acceptance_sha256", "0" * 64),
        ("acceptance_receipt", b"{}"),
        ("system_identifier_sha256", "0" * 64),
        ("owner_oid", 11),
        ("database_oid", 22),
        ("database_oid", True),
    ],
)
def test_wrong_external_pin_refused(evidence, field, bad):
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence, **{field: bad})


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("control_revision", True),
        ("control_revision", 0),
        ("reopen_authority", True),
        ("execution_authority", 0),
        ("postgres_started", True),
        ("durable_launch_sha256", "0" * 64),
        ("pg_control_sha256", "0" * 64),
        ("stopped_directory_identity", [True, 2]),
        ("working_directory", "/../runtime/data"),
        ("journal_sha256", []),
        ("extra", False),
    ],
)
def test_resealed_bad_inventory_refused(evidence, field, bad):
    evidence[0][field] = bad
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence)


@pytest.mark.parametrize(
    ("section", "field", "bad"),
    [
        ("native_result", "armed", True),
        ("native_result", "commit_attempts", True),
        ("native_result", "emergency_stop", False),
        ("native_result", "operation_id", "invalid"),
        (
            "private_parent_operation",
            "origin",
            "fresh_stopped0055_negative_stop_fixture",
        ),
        ("private_parent_operation", "owner_oid", 11),
        ("private_parent_operation", "cold_manifest_sha256", "0" * 64),
        ("source", "tree", "c" * 40),
    ],
)
def test_nested_binding_refused(evidence, section, field, bad):
    evidence[0][section][field] = bad
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence)


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("automatic_retry", True),
        ("returncode", False),
        ("execution_authority", True),
        ("stdout_sha256", "0" * 64),
        ("stderr_sha256", "0" * 64),
    ],
)
def test_resealed_bad_receipt_refused(evidence, field, bad):
    value, wrapper = evidence
    wrapper[field] = bad
    value["native_acceptance_sha256"] = custody._sha(_receipt(wrapper))
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence)


def test_journal_order_and_hash_refused(evidence):
    journals = evidence[0]["journal_sha256"]
    journals.reverse()
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence)
    journals.reverse()
    journals[2]["sha256"] = "0" * 64
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence)


@pytest.mark.parametrize(
    ("field", "bad"),
    [
        ("path", "postmaster.pid"),
        ("path", "../PG_VERSION"),
        ("path", "global/pg_control"),
        ("mode", 0o100644),
        ("size", True),
        ("extra", 0),
    ],
)
def test_malformed_tree_refused(evidence, field, bad):
    evidence[0]["entries"][1][field] = bad
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence)


def test_noncanonical_public_receipt_refused(evidence):
    value, wrapper = evidence
    raw = custody._canonical(wrapper)
    value["native_acceptance_sha256"] = custody._sha(raw)
    with pytest.raises(custody.RetainedBootstrapRefused):
        _verify(evidence, acceptance_receipt=raw, acceptance_sha256=custody._sha(raw))


@pytest.mark.parametrize("drift", ["origin", "receipt", "directory", "lock_profile"])
def test_pair_rejects_a_different_predecessor(evidence, monkeypatch, drift):
    current, wrapper = evidence
    previous = {
        "private_parent_operation": {
            "database_oid": 21,
            "maintenance_lock_profile_sha256": current["private_parent_operation"][
                "maintenance_lock_profile_sha256"
            ],
        },
        "native_result": {"after_sha256": _BEFORE},
        "accepted_native_result_sha256": current["native_result"][
            "native_predecessor_acceptance_sha256"
        ],
        "source_archive_sha256": _ARCHIVE,
        "stopped_directory_identity": [2, 3],
    }
    old_tree = [None, None, None, current["private_parent_operation"]["origin_sha256"]]
    if drift == "origin":
        old_tree[3] = "0" * 64
    elif drift == "receipt":
        previous["accepted_native_result_sha256"] = "0" * 64
    elif drift == "lock_profile":
        previous["private_parent_operation"]["maintenance_lock_profile_sha256"] = (
            "0" * 64
        )
    else:
        previous["stopped_directory_identity"] = current["stopped_directory_identity"]
    prior = custody._canonical(previous)
    monkeypatch.setattr(
        custody, "_stopped55_manifest_v1", lambda *args: (previous, old_tree)
    )
    monkeypatch.setattr(
        inventory, "verify_stopped0055_inventory_v1", lambda *args, **kw: (current, ())
    )
    with pytest.raises(custody.RetainedBootstrapRefused):
        inventory.verify_stopped0055_pair_v1(
            custody._canonical(current),
            expected_sha256="a" * 64,
            predecessor=prior,
            predecessor_sha256=custody._sha(prior),
            acceptance_receipt=_receipt(wrapper),
            acceptance_sha256=custody._sha(_receipt(wrapper)),
            system_identifier_sha256=_SYSTEM,
        )
