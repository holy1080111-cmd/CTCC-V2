"""Run a declared fault case only in the source-bound, disposable PG3 lab."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path

from scripts import retained_pg_bootstrap_custody_v1 as custody
from scripts.native_validation import prepare_pg3_fresh_native_v1 as protocol

FAULT_LANE_ENV = "CTCC_PG3_FAULT_LANE"
_TRACE_SOURCES = {
    "source/tests/native_pg3_fault_driver_v1.py": "driver",
    "source/tests/native_pg3_migration_faults_v1.py": "migration",
    "source/tests/native_pg3_stop_faults_v1.py": "stop",
    "source/scripts/retained_pg_bootstrap_custody_v1.py": "custody",
    "source/scripts/retained0017_owner_upgrade_0055_v1.py": "owner",
    "source/scripts/retained0055_negative_stop_reassert_v1.py": "negative",
}


def _need(condition):
    if not condition:
        raise ValueError("pg3_fresh_fault_supervisor_refused") from None


def _origin(lane):
    return (
        custody._Origin.FRESH_STOPPED55_NEGATIVE
        if lane.startswith("stop-")
        else custody._Origin.FRESH_FIXTURE
    )


def run_case(lane, node):
    _need(type(lane) is str and lane in protocol.FAULT_EXPECTED)
    expected_node, schema = protocol.lane_contracts()[lane]
    _need(node == expected_node and os.environ.get(FAULT_LANE_ENV) == lane)
    request_key = (
        "CTCC_NATIVE_MAINTENANCE_FRESH_STOP_REQUEST"
        if _origin(lane) is custody._Origin.FRESH_STOPPED55_NEGATIVE
        else "CTCC_NATIVE_MAINTENANCE_FRESH_REQUEST"
    )
    request_path = Path(os.environ[request_key])
    request, resources, source = custody._read_fresh_request(
        request_path, expected_schema=schema
    )
    manifest = custody.ROOT / "MANIFEST.sha256"
    _need(custody._sha(manifest.read_bytes()) == source["manifest"])
    result = custody._run_fixed_supervisor_v1(
        request, resources, source, _origin(lane), fault_lane=lane
    )
    protocol.verify_fault_receipt(result, lane)


async def _exercise(resources, source, lane):
    if _origin(lane) is custody._Origin.FRESH_STOPPED55_NEGATIVE:
        from tests.native_pg3_stop_faults_v1 import run_stop_fault

        return await run_stop_fault(resources, source, lane)
    from tests.native_pg3_migration_faults_v1 import run_migration_fault

    return await run_migration_fault(resources, source, lane)


def supervisor_main():
    phase = "admission"
    lane = None
    try:
        custody._linux()
        _need(
            Path(custody.__file__).resolve().parents[1] == Path("/run/resources/source")
        )
        raw = custody._private_bytes(Path("/run/fault-lane.json"), 256)
        control = json.loads(raw)
        _need(type(control) is dict and set(control) == {"lane"})
        _need(custody._canonical(control) == raw)
        lane = control["lane"]
        _need(type(lane) is str and lane in protocol.FAULT_EXPECTED)
        _, resources, source = custody._read_fresh_request(
            Path("/run/request.json"),
            expected_schema=protocol.lane_contracts()[lane][1],
        )
        _need(custody._current_executable_sha() == custody.PYTHON_ELF_SHA256)
        custody._require_runtime_provider(resources, logical=True)
        custody._verify_image(
            Path(resources.pg_rootfs), Path(resources.pg_inventory_file)
        )
        custody._verify_source(resources, source)
        custody._require_runtime_metadata_v1()
        phase = "isolated_fault"
        proof = asyncio.run(_exercise(resources, source, lane))
        _need(type(proof) is dict)
        phase = "readback"
        result = {
            **proof,
            "schema": protocol.FAULT_SCHEMA,
            "status": protocol.FAULT_STATUS,
            "fault": lane,
            "execution_authority": False,
        }
        protocol.verify_fault_receipt(result, lane)
        print(custody._canonical(result).decode("ascii"))
        return 0
    except BaseException as error:  # noqa: BLE001 -- never publish SQL, input, or private exception text.
        diagnostic = custody._safe_exception_chain_v1(error)
        try:
            custody._write_private(
                Path("/run/fresh-fault-exception-chain.private.json"),
                custody._canonical(diagnostic),
            )
        except (OSError, ValueError):
            pass
        if type(lane) is str and lane in protocol.FAULT_EXPECTED:
            frames = dict.fromkeys(
                f"{_TRACE_SOURCES[frame['source']]}@{frame['line']}"
                for node in diagnostic["nodes"]
                for frame in node["frames"]
                if frame["source"] in _TRACE_SOURCES
                and frame["function"] not in {"_need", "_require"}
                and 0 < frame["line"] <= 999999
            )
            detail = ",".join(tuple(frames)[-6:]) or "none"
            print(f"PG3_NATIVE_FAULT_TRACE:{lane}:{phase}:{detail}")
        return 2
