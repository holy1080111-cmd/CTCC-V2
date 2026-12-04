"""Normal native Stop on a fresh fixture and retained-lineage fault coverage."""

import pytest

from tests.integration.test_retained0017_owner_upgrade_0055_v1_pg import (
    _canonical_upgrade17_lab as _canonical_upgrade17_lab,  # noqa: PLC0414 -- explicit real pytest fixture re-export.
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_actual0055_negative_stop_preserves_rows_reasons_counters_and_one_uuid_journal():
    import os
    import sys

    from scripts import retained_pg_bootstrap_custody_v1 as custody
    from tests.retained_custody_fresh_stop_resource_v1 import (
        REQUEST_ENVIRONMENT,
        assert_fresh_stop_acceptance_data_v1,
        requested_fresh_stop_resource_v1,
    )

    assert sys.platform == "linux" and os.geteuid() == 0, (
        "The fixed-purpose fresh negative Stop supervisor requires an isolated root Linux worker"
    )
    try:
        request_file, request = requested_fresh_stop_resource_v1()
    except (OSError, ValueError):
        pytest.fail(
            f"A verified private fresh negative Stop request is required via {REQUEST_ENVIRONMENT}",
            pytrace=False,
        )

    manifest = (custody.ROOT / "MANIFEST.sha256").read_bytes()
    assert custody._sha(manifest) == request["source"]["manifest"], (
        "The fresh negative Stop request must match the running test source manifest"
    )
    test_file = (
        custody.ROOT / "tests/integration/test_retained0055_negative_stop_v1_pg.py"
    )
    relative = test_file.relative_to(custody.ROOT).as_posix()
    entry = f"{custody._sha(test_file.read_bytes())}  {relative}".encode("ascii")
    assert manifest.splitlines().count(entry) == 1, (
        "The source manifest must bind this exact integration test"
    )

    result = custody.run_fresh_stopped0055_negative_acceptance_supervisor_v1(
        request_file
    )
    assert_fresh_stop_acceptance_data_v1(result)


async def test_actual0055_negative_stop_failure_after_real_journal_insert_rolls_everything_back(
    request,
):
    from tests.native_pg3_fault_driver_v1 import run_case

    lane = "stop-journal-rollback"
    run_case(lane, request.node.nodeid)


async def test_actual0055_negative_stop_real_commit_lost_result_is_terminal_and_not_repeated(
    request,
):
    from tests.native_pg3_fault_driver_v1 import run_case

    lane = "stop-lost-commit"
    run_case(lane, request.node.nodeid)


@pytest.mark.parametrize("fault", ("control_trigger_body", "audit_default"))
async def test_actual0055_negative_stop_refuses_foreign_callback_without_invoking_it(
    fault, request
):
    from tests.native_pg3_fault_driver_v1 import run_case

    lane = (
        "stop-trigger-canary"
        if fault == "control_trigger_body"
        else "stop-default-canary"
    )
    run_case(lane, request.node.nodeid)
