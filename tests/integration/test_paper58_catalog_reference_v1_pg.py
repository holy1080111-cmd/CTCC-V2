"""Two fresh source58 DATA references; no preserved state or Paper actor.

The unchanged canonical55 fixture owns each unique role/database and cleanup.
No schema/role/runtime permission is inferred for a later restricted actor.
"""

import pytest

from scripts import paper58_catalog_reference_v1 as reference
from scripts.paper58_container_provision_database_v1 import (
    observe_fresh_native55_predecessor_v1 as _native55_predecessor,
)
from scripts.paper58_container_provision_database_v1 import (
    upgrade_fresh_original55_to58_v1 as _upgrade_original55_to58,
)
from tests.integration import test_canonical0055_catalog_reference_v1_pg as original55

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
_canonical_fresh55 = original55._canonical_fresh55


@pytest.mark.parametrize("label", ("a", "b"))
async def test_actual0058_fresh_structural_reference(label, _canonical_fresh55):
    owner, cluster_sha256 = _canonical_fresh55
    predecessor, observation = await _native55_predecessor(owner)
    async with owner.begin() as connection:
        await connection.exec_driver_sql(
            "SET LOCAL search_path TO public, pg_catalog, pg_temp"
        )
        await connection.run_sync(_upgrade_original55_to58)
    async with owner.connect() as connection, connection.begin():
        for query in (
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY",
            "SET LOCAL search_path TO pg_catalog",
            "SET LOCAL TIME ZONE 'UTC'",
            "SET LOCAL synchronous_commit='on'",
            "SET LOCAL lock_timeout='1000ms'",
            "SET LOCAL statement_timeout='30000ms'",
            "SET LOCAL idle_in_transaction_session_timeout='30000ms'",
        ):
            await connection.exec_driver_sql(query)
        raw, safety = await reference.capture_fresh_catalog58_v1(connection)
    # The exporter/normalizer/pair contract is deliberately a NEW purpose.
    # Its implementation must be complete before this unsealed node can run.
    reference.record_reference_v1(
        label,
        raw,
        {
            "schema": reference.RECEIPT_SCHEMA,
            "fresh_fixture_only": True,
            "canonical55_fixture": original55.reference.MODULE,
            "original55_to58_migrations_unmodified": True,
            "fixture_only_stopped_genesis_inserted": False,
            "predecessor_native55_catalog": predecessor,
            "predecessor_native55_observation": observation,
            "cluster_system_identifier_sha256": cluster_sha256,
            "safety": safety,
            "preserved_data_opened": False,
            "owner58_actor_admission": False,
            "paper_actor_admission": False,
            "startup_admission": False,
            "execution_authority": False,
        },
    )
