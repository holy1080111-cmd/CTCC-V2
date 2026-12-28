"""Offline verification of a sealed, stopped DB0055 revision-1 inventory.

Only independently pinned evidence bytes are inputs. The returned tree describes
the seal, without inspecting a directory or granting authority to reopen it.
"""

import json
import os
import re
import stat
from uuid import UUID

from scripts import retained_pg_bootstrap_custody_v1 as custody

_SCHEMA = "ctcc.retained_pg.stopped_0055_negative_stop_physical_inventory.v1"
_PHASES = ("ready", "claimed", "commit_attempted", "readback_only")
_DIRECTORY = re.compile(
    r"/(?:[^/]+/)*ctcc-retained-stopped55-negative-stop-[0-9a-f]{32}"
    r"/operations/ctcc-preserved-supervisor-[0-9a-f]{32}"
    r"/runtime/operations/ctcc-stopped0055-readonly-[0-9a-f]{32}/runtime/data"
)


def _digest(value: str) -> str:
    custody._need(type(value) is str and custody._HEX.fullmatch(value) is not None)
    return value


def _read(raw: bytes, pin: str, maximum: int) -> dict:
    custody._need(type(raw) is bytes and 0 < len(raw) <= maximum)
    custody._need(custody._sha(raw) == _digest(pin))
    value = json.loads(raw)
    custody._need(type(value) is dict)
    return value


def _exact(value, expected):
    # Canonical bytes distinguish JSON booleans from equal Python integers.
    custody._need(custody._canonical(value) == custody._canonical(expected))


def _acceptance(raw, pin, predecessor_sha256):
    wrapper = _read(raw, pin, 65536)
    rendered = json.dumps(wrapper, sort_keys=True, indent=2, allow_nan=False) + "\n"
    custody._need(raw == rendered.encode("ascii"))
    result = wrapper["canonical_result"]
    operation = UUID(result["operation_id"])
    custody._need(operation.version == 4)
    before = _digest(result["before_snapshot_sha256"])
    after = _digest(result["after_snapshot_sha256"])
    eligibility = _digest(result["negative_eligibility_sha256"])
    custody._need(before != after)
    _exact(
        result,
        {
            "schema": "ctcc.retained0055.negative_stop_reassertion.v1",
            "status": custody._STOPPED55_NEGATIVE_STATUS,
            "operation_id": str(operation),
            "database_head": "0055",
            "control_revision": 1,
            "armed": False,
            "emergency_stop": True,
            "restart_latch_required": True,
            "independent_readbacks": 2,
            "before_snapshot_sha256": before,
            "after_snapshot_sha256": after,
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
            "native_predecessor_acceptance_sha256": _digest(
                result["native_predecessor_acceptance_sha256"]
            ),
            "negative_eligibility_sha256": eligibility,
            "owned_server_fast_shutdown_verified": True,
            "stopped_inventory_sha256": predecessor_sha256,
            "stopped_source_unchanged_verified": True,
        },
    )
    source = wrapper["source"]
    custody._need(set(source) == {"commit", "tree", "archive", "manifest"})
    for field in ("commit", "tree"):
        custody._need(custody._GIT.fullmatch(source[field]) is not None)
    _digest(source["archive"])
    _digest(source["manifest"])
    _exact(
        wrapper,
        {
            "automatic_retry": False,
            "canonical_result": result,
            "execution_authority": False,
            "launch_sha256": _digest(wrapper["launch_sha256"]),
            "negative_eligibility_sha256": eligibility,
            "returncode": 0,
            "scope_sha256": _digest(wrapper["scope_sha256"]),
            "source": source,
            "stderr_sha256": custody._sha(b""),
            "stdin_sha256": _digest(wrapper["stdin_sha256"]),
            "stdout_sha256": custody._sha(custody._canonical(result) + b"\n"),
        },
    )
    return wrapper


def _tree(value, raw):
    entries = value["entries"]
    custody._need(type(entries) is list and type(value["regular_bytes"]) is int)
    parsed = custody._cold_tree_entries_v1(
        value, origin_sha256=custody._sha(_SCHEMA.encode("ascii") + b"\x00" + raw)
    )
    files, directories, _, _ = parsed
    previous = None
    for entry in entries:
        path = entry["path"]
        if path in directories:
            custody._need(
                set(entry) == {"path", "mode"} and entry["mode"] == stat.S_IFDIR | 0o700
            )
        else:
            custody._need(
                set(entry) == {"path", "mode", "size", "sha256"}
                and entry["mode"] == stat.S_IFREG | 0o600
            )
        parts = path.split("/") if path else []
        custody._need(len(parts) <= 32 and (previous is None or previous < parts))
        previous = parts
    custody._need(
        {"global/pg_control", "PG_VERSION", "postgresql.auto.conf"} <= files.keys()
    )
    custody._need(files["global/pg_control"][0] > 0)
    return parsed


def verify_stopped0055_inventory_v1(
    raw: bytes,
    *,
    expected_sha256: str,
    predecessor_sha256: str,
    acceptance_receipt: bytes,
    acceptance_sha256: str,
    database_oid: int,
    owner_oid: int,
    system_identifier_sha256: str,
) -> tuple[dict, tuple]:
    """Return the canonical manifest and custody tree tuple, or refuse.

    The independently pinned inventory binds the predecessor's domain digest;
    recomputing that digest would require the predecessor bytes. This verifier
    checks only sealed evidence, never the current physical database state.
    """
    try:
        custody._need(type(database_oid) is int and 0 < database_oid < 2**32)
        custody._need(type(owner_oid) is int and owner_oid == 10)
        _digest(system_identifier_sha256)
        _digest(predecessor_sha256)
        custody._need(predecessor_sha256 != expected_sha256)
        value = _read(raw, expected_sha256, 16 * 1024 * 1024)
        custody._need(raw == custody._canonical(value))
        wrapper = _acceptance(acceptance_receipt, acceptance_sha256, predecessor_sha256)
        result = wrapper["canonical_result"]
        archive = wrapper["source"]["archive"]
        parent = value["private_parent_operation"]
        binding = {
            "schema": "ctcc.retained_pg.live_bootstrap_journal.v1",
            "operation_id": UUID(result["operation_id"]).hex,
            "origin": custody._Origin.STOPPED55_NEGATIVE.value,
            "origin_sha256": _digest(parent["origin_sha256"]),
            "cold_manifest_sha256": predecessor_sha256,
            "source_archive_sha256": archive,
            "system_identifier_sha256": system_identifier_sha256,
            "database_oid": database_oid,
            "owner_oid": owner_oid,
            "execution_authority": False,
            "reviewed_snapshot_sha256": result["before_snapshot_sha256"],
            "observed_provider_locator_sha256": _digest(
                parent["observed_provider_locator_sha256"]
            ),
            "maintenance_lock_profile_sha256": _digest(
                parent["maintenance_lock_profile_sha256"]
            ),
        }
        journals = [
            {
                "phase": phase,
                "sha256": custody._sha(
                    custody._canonical({**binding, "step": step, "phase": phase})
                ),
            }
            for step, phase in enumerate(_PHASES)
        ]
        marker = {
            "schema": "ctcc.retained_pg.stopped0055_negative_stop_launch.v1",
            "stopped_inventory_sha256": predecessor_sha256,
            "negative_eligibility_sha256": result["negative_eligibility_sha256"],
            "reviewed_snapshot_sha256": result["before_snapshot_sha256"],
            "source_archive_sha256": archive,
            "automatic_retry": False,
            "execution_authority": False,
        }
        directory = value["working_directory"]
        custody._need(_DIRECTORY.fullmatch(directory) is not None)
        custody._relative(directory[1:])
        identity = value["stopped_directory_identity"]
        custody._need(type(identity) is list and len(identity) == 2)
        custody._need(all(type(part) is int and 0 < part < 2**64 for part in identity))
        parsed = _tree(value, raw)
        _exact(
            value,
            {
                "schema": _SCHEMA,
                "database_head": "0055",
                "control_revision": 1,
                "after_snapshot_sha256": result["after_snapshot_sha256"],
                "native_acceptance_sha256": acceptance_sha256,
                "windows_launch_sha256": wrapper["launch_sha256"],
                "durable_launch_sha256": custody._sha(custody._canonical(marker)),
                "negative_eligibility_sha256": result["negative_eligibility_sha256"],
                "predecessor_inventory_sha256": predecessor_sha256,
                "source_archive_sha256": archive,
                "system_identifier_sha256": system_identifier_sha256,
                "journal_sha256": journals,
                "pg_control_sha256": parsed[0]["global/pg_control"][1],
                "postgres_started": False,
                "execution_authority": False,
                "reopen_authority": False,
                "native_result": result,
                "private_parent_operation": binding,
                "source": wrapper["source"],
                "working_directory": directory,
                "stopped_directory_identity": identity,
                "entries": value["entries"],
                "regular_bytes": value["regular_bytes"],
            },
        )
        return value, parsed
    except (
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        OverflowError,
        RecursionError,
    ):
        raise custody.RetainedBootstrapRefused(
            "retained0055_stop_inventory_refused"
        ) from None


def verify_stopped0055_pair_v1(
    raw: bytes,
    *,
    expected_sha256: str,
    predecessor: bytes,
    predecessor_sha256: str,
    acceptance_receipt: bytes,
    acceptance_sha256: str,
    system_identifier_sha256: str,
) -> tuple[dict, tuple]:
    """Bind revision 1 to the independently pinned revision-0 seal."""
    try:
        prior = _read(predecessor, predecessor_sha256, 16 * 1024 * 1024)
        database_oid = prior["private_parent_operation"]["database_oid"]
        request = {
            "predecessor": {
                "physical_inventory_sha256": predecessor_sha256,
                "native_acceptance_sha256": prior["accepted_native_result_sha256"],
                "source_archive_sha256": prior["source_archive_sha256"],
                "after_sha256": prior["native_result"]["after_sha256"],
            },
            "route": {
                "database_oid": database_oid,
                "owner_oid": 10,
                "cluster_system_identifier_sha256": system_identifier_sha256,
            },
        }
        original, old_tree = custody._stopped55_manifest_v1(predecessor, request)
        current, tree = verify_stopped0055_inventory_v1(
            raw,
            expected_sha256=expected_sha256,
            predecessor_sha256=predecessor_sha256,
            acceptance_receipt=acceptance_receipt,
            acceptance_sha256=acceptance_sha256,
            database_oid=database_oid,
            owner_oid=10,
            system_identifier_sha256=system_identifier_sha256,
        )
        custody._need(
            current["private_parent_operation"]["origin_sha256"] == old_tree[3]
            and current["private_parent_operation"]["maintenance_lock_profile_sha256"]
            == original["private_parent_operation"]["maintenance_lock_profile_sha256"]
            and current["native_result"]["native_predecessor_acceptance_sha256"]
            == original["accepted_native_result_sha256"]
            and current["stopped_directory_identity"]
            != original["stopped_directory_identity"]
        )
        return current, tree
    except (
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        OverflowError,
        RecursionError,
    ):
        raise custody.RetainedBootstrapRefused(
            "retained0055_stop_inventory_refused"
        ) from None


def verify_stopped0055_files_v1(directory_fd: int, raw: bytes, **pins) -> dict:
    """Check a held stopped directory against both seals without starting PG."""
    try:
        current, tree = verify_stopped0055_pair_v1(raw, **pins)
        before = os.fstat(directory_fd)
        custody._need(
            [before.st_dev, before.st_ino] == current["stopped_directory_identity"]
        )
        custody._verify_cold_tree(directory_fd, tree)
        custody._need(
            custody._stable(before) == custody._stable(os.fstat(directory_fd))
        )
    except (OSError, ValueError, TypeError, OverflowError):
        raise custody.RetainedBootstrapRefused(
            "retained0055_stop_files_refused"
        ) from None
    return {
        "schema": "ctcc.retained_pg.stopped0055_sealed_file_check.v1",
        "status": "STOPPED0055_FILES_VERIFIED",
        "database_head": "0055",
        "control_revision": 1,
        "physical_inventory_sha256": pins["expected_sha256"],
        "predecessor_inventory_sha256": pins["predecessor_sha256"],
        "files": len(tree[0]),
        "directories": len(tree[1]),
        "bytes": current["regular_bytes"],
        "postgres_started": False,
        "reopen_authority": False,
        "execution_authority": False,
    }
