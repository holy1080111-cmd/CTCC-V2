"""Validate test data for a fresh, native stopped-0055 negative Stop."""

from __future__ import annotations

import json
import os
from pathlib import Path
from uuid import UUID

from scripts import retained_pg_bootstrap_custody_v1 as custody
from scripts.evidence_json import read_evidence_json
from tests.retained_custody_fresh_resource_v1 import (
    HEX64,
    assert_fresh_acceptance_data_v1,
    fresh_request_data_v1,
)

REQUEST_ENVIRONMENT = "CTCC_NATIVE_MAINTENANCE_FRESH_STOP_REQUEST"
REQUEST_SCHEMA = "ctcc.retained_pg.fresh_stopped0055_negative_acceptance_request.v1"
RESULT_SCHEMA = "ctcc.retained_pg.fresh_stopped0055_negative_acceptance_result.v1"
RESULT_STATUS = "FRESH_CANONICAL17_TO_STOPPED0055_NORMAL_NEGATIVE_STOP_VERIFIED"
_FRESH_MIGRATION_KEYS = {
    "schema",
    "status",
    "origin",
    "database_head",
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
    "independent_readbacks",
    "commit_attempts",
    "preserved_pg_inputs_read",
    "control_revision",
    "exchange_flat",
    "row_encoding",
    "cold_manifest_sha256",
    "origin_sha256",
    "system_identifier_sha256",
    "before_sha256",
    "after_sha256",
}


def _need(condition):
    if condition is not True:
        raise ValueError("fresh_stopped0055_negative_stop_test_data_invalid") from None


def _canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")


def _request_data(raw):
    _need(type(raw) is bytes and 0 < len(raw) <= 65536)
    request = read_evidence_json(raw)
    _need(
        type(request) is dict
        and set(request) == {"schema", "resources", "source"}
        and request["schema"] == REQUEST_SCHEMA
    )
    expected = {
        **fresh_request_data_v1(request["resources"], request["source"]),
        "schema": REQUEST_SCHEMA,
    }
    _need(raw == _canonical(expected))
    return expected


def requested_fresh_stop_resource_v1():
    """Load only an explicitly supplied root-only request for this single test."""
    value = os.environ.get(REQUEST_ENVIRONMENT)
    _need(os.name == "posix" and type(value) is str and 0 < len(value) <= 2048)
    path = Path(value)
    _need(
        path.is_absolute()
        and path.as_posix() == value
        and ".." not in path.parts
        and path.name != ""
        and "\\" not in value
        and not any(ord(char) < 32 or ord(char) == 127 for char in value)
    )
    custody._private_parent(path.parent)
    return path, _request_data(custody._private_bytes(path, 65536))


def _exact_fields(value, fixed, variable):
    _need(type(value) is dict and set(value) == fixed.keys() | variable)
    _need(
        all(
            type(value[name]) is type(wanted) and value[name] == wanted
            for name, wanted in fixed.items()
        )
    )


def _digest(value):
    return type(value) is str and HEX64.fullmatch(value) is not None


def _assert_normal_stop(value):
    fixed = {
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
    }
    _exact_fields(
        value,
        fixed,
        {"operation_id", "before_snapshot_sha256", "after_snapshot_sha256"},
    )
    operation = value["operation_id"]
    _need(type(operation) is str and len(operation) == 36)
    try:
        parsed = UUID(operation)
    except ValueError:
        _need(False)
    _need(parsed.version == 4 and str(parsed) == operation)
    before, after = value["before_snapshot_sha256"], value["after_snapshot_sha256"]
    _need(_digest(before) and _digest(after) and before != after)


def assert_fresh_stop_acceptance_data_v1(value):
    """Assert the complete observed fixture, migration and negative Stop proof."""
    fixed = {
        "schema": RESULT_SCHEMA,
        "status": RESULT_STATUS,
        "origin": "fresh_stopped0055_negative_stop_fixture",
        "stopped_source_unchanged_verified": True,
        "distinct_working_copy_verified": True,
        "owned_server_fast_shutdown_verified": True,
        "commit_attempts": 1,
        "preserved_pg_inputs_read": 0,
        "execution_authority": False,
    }
    _exact_fields(
        value,
        fixed,
        {"fresh_migration", "normal_stop", "stopped_fixture_inventory_sha256"},
    )
    _need(_digest(value["stopped_fixture_inventory_sha256"]))
    fresh = value["fresh_migration"]
    _need(type(fresh) is dict and set(fresh) == _FRESH_MIGRATION_KEYS)
    assert_fresh_acceptance_data_v1(fresh)
    _need(fresh["before_sha256"] != fresh["after_sha256"])
    _assert_normal_stop(value["normal_stop"])
    return value
