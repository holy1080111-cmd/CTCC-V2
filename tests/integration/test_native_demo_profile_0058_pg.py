"""Actual isolated TLS DB0058 Demo and stopped DB0061 recovery graphs.

This case is authored for the explicit hosted lab. Collection is not execution.
It creates a UUID-named disposable database and three roles, grants the unchanged
44-statement Demo plan, and proves the real successor graph and held Control.
"""

import asyncio
import json
import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.models.demo_automation import DemoAutomationState
from app.database.models.okx_demo import OkxDemoSyncCheckpoint
from app.database.repositories import native_issuer_transaction as issuer
from app.database.repositories import native_leverage_configuration_cold_0061_v1 as cold
from app.database.repositories import native_leverage_configuration_v55 as configuration
from app.database.repositories import qualification_native_checkpoint_v2 as checkpoint
from app.database.repositories.account_capture_journal import (
    AccountCaptureJournalRepository,
)
from app.database.repositories.demo_automation import DemoAutomationRepository
from app.database.repositories.demo_control import DemoControlRepository
from app.database.repositories.demo_control_current56_v1 import (
    DemoControlRepository0056V1,
)
from app.database.repositories.public_runtime_bundle_custody import (
    RuntimeBundleCustodyRepository,
)
from app.database.repositories.qualification_ledger import QualificationLedgerRepository
from app.demo_automation import native_journal_readout_v1 as journal_readout
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_leverage_configuration_schema_v55 as configuration_schema
from app.domain import native_protective_hold_schema_v58 as hold
from app.domain.source_primitives import canonical, decode, sha
from app.exchange.okx import (
    native_demo_leverage_configuration_transport_v1 as root_configuration,
)
from app.exchange.okx import native_demo_transport_v2 as transport
from app.exchange.okx import native_demo_write_v2 as root
from app.trade_qualification import account_current_source_verifier as current
from app.trade_qualification import account_observation_index as observed
from app.trade_qualification import captured_execution_mode_v1 as execution_mode
from app.trade_qualification import demo_control as control
from app.trade_qualification import native_controlled_account_source_v6 as native
from app.trade_qualification import native_flat_leverage_account_source_v1 as flat
from app.trade_qualification import native_leverage_configuration_v1 as actor
from app.trade_qualification.demo_control import ControlScope
from app.trade_qualification.reservations import LedgerScope
from tests.controlled_writer_coverage_fixtures import _store_control_fixture
from tests.integration import (
    test_collector_issued_revision_sql_component_pg as lineage_fixture,
)
from tests.integration.test_gate3_fitted_candidate_custody_pg import (
    _isolated_tls_database_config,
)
from tests.integration.test_native_protective_hold_schema_v58_pg import _upgrade
from tests.unit.native_function_primitive_fixture_v1 import foreign_primitive_v1

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
async def _actual58_demo_lab():
    url, tls = _isolated_tls_database_config()
    nonce = uuid4().hex[:12]
    database = "ctcc_demo58_" + nonce
    names = tuple("ctcc_demo58_" + label + "_" + nonce for label in ("w", "c", "f"))
    admin = create_async_engine(
        url, poolclass=NullPool, connect_args={"ssl": tls}, hide_parameters=True
    )
    owner, engines, created_roles, created = None, [], [], False
    try:
        async with admin.connect() as connection:
            await connection.execution_options(isolation_level="AUTOCOMMIT")
            await connection.exec_driver_sql(f'CREATE DATABASE "{database}"')
            created = True
        owner = create_async_engine(
            url.set(database=database),
            poolclass=NullPool,
            connect_args={"ssl": tls},
            hide_parameters=True,
        )
        async with owner.begin() as connection:
            await connection.run_sync(_upgrade)
            for name in names:
                await connection.exec_driver_sql(
                    f'CREATE ROLE "{name}" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
                )
                created_roles.append(name)
                await connection.exec_driver_sql(
                    f'GRANT CONNECT ON DATABASE "{database}" TO "{name}"'
                )
            for grant in profiles.grant_plan(profiles.DB0058, names):
                await connection.exec_driver_sql(grant.sql())
        for name in names:
            engines.append(
                create_async_engine(
                    url.set(database=database, username=name),
                    poolclass=NullPool,
                    connect_args={"ssl": tls},
                    hide_parameters=True,
                )
            )
        factories = tuple(
            async_sessionmaker(engine, autoflush=False, expire_on_commit=False)
            for engine in engines
        )
        selected = ConfiguredNativeDemoFactoriesV2(*factories, *engines[1:])
        yield owner, selected, names
    finally:
        for engine in engines:
            await engine.dispose()
        if owner is not None:
            await owner.dispose()
        try:
            async with admin.connect() as connection:
                await connection.execution_options(isolation_level="AUTOCOMMIT")
                if created:
                    await connection.exec_driver_sql(
                        f'DROP DATABASE "{database}" WITH (FORCE)'
                    )
                for name in created_roles:
                    await connection.exec_driver_sql(f'DROP ROLE IF EXISTS "{name}"')
        finally:
            await admin.dispose()


async def test_actual0058_restricted_demo_profile_retains_full_graph_and_protective_guards(
    _actual58_demo_lab, request
):
    owner, selected, _ = _actual58_demo_lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    assert roles.observation.database_head == "0058"
    assert roles.execution_authority is roles.startup_admission is False
    assert checkpoint._profile_for_original_roles_v1(roles) is profiles.DB0058
    scope = LedgerScope(
        environment="demo", account_id="730058", settlement_currency="USDT"
    )
    control_scope = ControlScope(scope.environment, scope.account_id)
    owner_factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    stopped = await DemoControlRepository(
        owner_factory, clock=lambda: datetime.now(UTC)
    ).latch_stop(control_scope, command_id="a" * 64)
    await QualificationLedgerRepository(
        owner_factory, clock=lambda: datetime.now(UTC)
    ).initialize_capture_scope(scope)
    async with (
        selected.writer_factory() as session,
        session.begin(),
        checkpoint.held_qualification_checkpoint_0056_v1(
            selected, session, control_scope, roles=roles
        ) as held,
    ):
        assert held.profile is profiles.DB0058
        assert (
            held.control.database_head
            == held.control.writer_catalog.database_head
            == "0058"
        )
        assert held.control.control.state == stopped.state
        local = QualificationLedgerRepository(
            selected.writer_factory, clock=lambda: datetime.now(UTC)
        )
        await checkpoint.require_held_event_journal_write_0056_v1(
            local, session, scope, held
        )
        actual_issuer, metadata = await issuer.read_actual_native_issuer_transaction(
            session
        )
        assert actual_issuer.head == "0058" and actual_issuer.role_oid == metadata[3]
        assert (
            actual_issuer.native_definitions_sha256
            == roles.observation.inherited_native_definitions_sha256
        )
        assert (
            await session.scalar(text("SELECT version_num FROM public.alembic_version"))
        ) == "0058"
        assert (
            await session.scalar(
                text(
                    "SELECT pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(prosrc,'UTF8')),'hex') FROM pg_catalog.pg_proc WHERE oid='public.qualification_reservation_update()'::regprocedure"
                )
            )
        ) == hold.CURRENT_BODY_SHA256
        await held.recheck_catalog()
    # Dedicated producer re-observes the actual source-bound PG17/TLS graph;
    # optional emission does not alter this test's assertion or admission.
    # Execute the actual journal route helper and restricted writer verifier,
    # not only its SELECT or a mocked context. This lab has a stopped synthetic
    # scope and no reservations; local empty DATA is not exchange flatness.
    from app.demo_automation import native_journal_readout_v1 as journal
    from scripts.current0058_profile_measurement_v1 import record_profile_if_requested

    factory, engine, names, route = journal._local_writer_pins_v1(selected)
    async with (
        factory() as session,
        session.begin(),
        journal.database._verified_terminal_writer(
            session, engine, roles, names, route, profile=profiles.DB0058
        ),
    ):
        raw = dict(
            (
                await session.execute(
                    journal._QUERY, {"uid": scope.account_id, "limit": 20}
                )
            )
            .mappings()
            .one()
        )
        assert raw["pending_leverage_configurations"] == []
        view = journal._readout(raw, uid=scope.account_id, head="0058", limit=20)
        assert view.total_native == view.unresolved_native == view.unresolved_other == 0
        assert (
            view.entries == ()
            and view.account_complete is view.execution_authority is False
        )

    await record_profile_if_requested(owner, selected, case=request.node.name)


async def test_actual0058_history_genesis_holds_stop_through_b3_append(
    _actual58_demo_lab, monkeypatch
):
    """Synthetic identity/source inputs with the actual restricted TLS writer and UID lock."""
    from app.database.repositories import account_observation_index as index
    from app.demo_automation import native_server_selectors_v2 as selectors
    from tests.integration.test_account_observation_index_repository import (
        additional_capture,
        now,
    )

    owner, selected, _ = _actual58_demo_lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    scope = LedgerScope(
        environment="demo", account_id="730058", settlement_currency="USDT"
    )
    control_scope = ControlScope(scope.environment, scope.account_id)
    owner_factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    control_repo = DemoControlRepository(owner_factory, clock=now)
    await control_repo.latch_stop(control_scope, command_id="a" * 64)
    await QualificationLedgerRepository(
        owner_factory, clock=now
    ).initialize_capture_scope(scope)
    reference, window = await additional_capture(
        monkeypatch,
        index.AccountObservationIndexRepository(owner_factory, clock=now),
        scope,
        [],
    )
    selection = SimpleNamespace(
        factories=selected, scope_config=SimpleNamespace(expected_uid=scope.account_id)
    )

    def signed_selector_fixture(value):
        assert value is selection
        return roles

    monkeypatch.setattr(
        selectors, "_history_bootstrap_roles_0058", signed_selector_fixture
    )
    read_stopped = index._read_stopped_history_control_0058
    async with selected.writer_factory() as session, session.begin():
        first = await read_stopped(session, scope, selection)

    await control_repo.latch_stop(control_scope, command_id="b" * 64)
    repo = index.AccountObservationIndexRepository(selected.writer_factory, clock=now)
    with pytest.raises(
        observed.AccountObservationError, match="0058_bootstrap_stop_changed"
    ):
        await repo._append(
            scope, reference, window, 0, _stopped_history_0058=(selection, first)
        )
    assert await repo._batch(scope) is None
    async with selected.writer_factory() as session, session.begin():
        current = await read_stopped(session, scope, selection)
    assert current.control.event_sha256 != first.control.event_sha256

    held_before_write = []

    async def observe_competing_writer(session, measured_scope, selected_source):
        stopped = await read_stopped(session, measured_scope, selected_source)
        assert session.in_transaction()
        async with owner_factory() as other, other.begin():
            acquired = await other.scalar(
                text("SELECT pg_catalog.pg_try_advisory_xact_lock(:key)"),
                {"key": control.account_lock_key(control_scope)},
            )
        assert acquired is False
        held_before_write.append(stopped.control.event_sha256)
        return stopped

    monkeypatch.setattr(
        index, "_read_stopped_history_control_0058", observe_competing_writer
    )
    admitted = await repo._append(
        scope, reference, window, 0, _stopped_history_0058=(selection, current)
    )
    assert held_before_write == [current.control.event_sha256]
    assert admitted.sequence == 1 and admitted.execution_authority is False
    async with owner_factory() as other, other.begin():
        assert (
            await other.scalar(
                text("SELECT pg_catalog.pg_try_advisory_xact_lock(:key)"),
                {"key": control.account_lock_key(control_scope)},
            )
            is True
        )


async def test_actual0058_leverage_catalog_and_journal_keep_the_original_writer(
    _actual58_demo_lab,
):
    owner, selected, _ = _actual58_demo_lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    scope = LedgerScope(
        environment="demo", account_id="730458", settlement_currency="USDT"
    )
    control_scope = ControlScope(scope.environment, scope.account_id)
    owner_factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    stopped = await DemoControlRepository(
        owner_factory, clock=lambda: datetime.now(UTC)
    ).latch_stop(control_scope, command_id="b" * 64)
    await QualificationLedgerRepository(
        owner_factory, clock=lambda: datetime.now(UTC)
    ).initialize_capture_scope(scope)

    local = QualificationLedgerRepository(
        selected.writer_factory, clock=lambda: datetime.now(UTC)
    )
    reads = []
    for _ in range(2):
        async with (
            selected.writer_factory() as session,
            session.begin(),
            checkpoint.held_qualification_checkpoint_0056_v1(
                selected, session, control_scope, roles=roles
            ) as held,
        ):
            catalog = await configuration.verify_actual_configuration_catalog_v1(
                session, _held0056=held
            )
            assert catalog is held.control.writer_catalog
            assert catalog.database_head == "0058"
            assert catalog.admission == "DENY" and catalog.execution_authority is False
            row = await local._locked(session, scope)
            journal = await local._inspect_prospective_event_journal_locked(
                session, scope, row, _held0056=held
            )
            assert journal.consumed_event_keys == frozenset()
            assert journal.observed_at <= journal.received_at
            record = json.loads(journal.document_json)
            assert record["account_revision"] == record["ledger_revision"] == 0
            assert record["claims_sha256"] is None
            control_state, event_sha256 = await held.recheck_control()
            assert control_state == stopped.state
            assert event_sha256 == stopped.event_sha256
            actual, metadata = await issuer.read_actual_native_issuer_transaction(
                session
            )
            assert actual.head == "0058"
            reads.append((session, actual, metadata))

    first, second = reads
    assert first[0] is not second[0]
    assert first[1].role_oid == second[1].role_oid
    assert (
        first[1].native_definitions_sha256
        == second[1].native_definitions_sha256
        == roles.observation.inherited_native_definitions_sha256
    )
    assert first[2][8] != second[2][8]
    assert first[2][9] <= second[2][9]


async def _flat_configuration_lineage(monkeypatch, owner, selected):
    # The declared synthetic venue fixture signs its V7 observations with this
    # session binding from capture start. Retained events are never relabelled.
    session_binding_id = "c" * 64
    owner_token = b"T" * 32
    wire = lineage_fixture.seed.wire_fixture
    record_original = wire.recorded_v7

    async def record_v7(monkeypatch, *, pages, plan_changes):
        return await record_original(
            monkeypatch,
            pages=pages,
            plan_changes={**plan_changes, "session_binding_id": session_binding_id},
        )

    async def seed_disarmed_control(session, *, uid):
        now = datetime.now(UTC)
        state = control.acquire(
            None,
            scope=ControlScope("demo", uid),
            owner_sha256=control.owner_binding(owner_token),
            pins=control.ControlPins(
                "1" * 64, "2" * 64, sha(session_binding_id.encode("ascii"))
            ),
            now=now,
        )
        await _store_control_fixture(
            session, state, command_id="3" * 64, action="acquire", previous_sha256=None
        )
        session.add_all(
            [
                DemoAutomationState(id=1, session_date=now.date(), control_revision=1),
                OkxDemoSyncCheckpoint(
                    id=1,
                    status="reconciled",
                    reconciled_at=now,
                    details={
                        "account_uid_sha256": sha(uid.encode("ascii")),
                        "credential_session_binding_id": session_binding_id,
                    },
                ),
            ]
        )

    lab = SimpleNamespace(
        admin=owner,
        factory=selected.writer_factory,
        custody=RuntimeBundleCustodyRepository(selected.custody_factory),
    )
    with monkeypatch.context() as ingress:
        ingress.setattr(wire, "recorded_v7", record_v7)
        ingress.setattr(
            lineage_fixture, "seed_controlled_writer_control", seed_disarmed_control
        )
        item = await lineage_fixture._manual_parents(ingress, lab)
    return item, owner_token


async def _flat_configuration_context(selected, roles, lineage, *, target=3):
    scope = lineage.scope
    factory = selected.writer_factory
    ledger = QualificationLedgerRepository(factory, clock=lambda: datetime.now(UTC))
    journal = AccountCaptureJournalRepository(factory, clock=lambda: datetime.now(UTC))
    async with (
        factory() as session,
        session.begin(),
        checkpoint.held_qualification_checkpoint_0056_v1(
            selected,
            session,
            ControlScope(scope.environment, scope.account_id),
            roles=roles,
        ) as held,
    ):
        state, event = await held.recheck_control()
        row = await ledger._locked(session, scope)
        scope_json = configuration._row(
            {name: getattr(row, name) for name in configuration._SCOPE_NAMES},
            configuration._SCOPE_NAMES,
        )
        local = await ledger._read_portfolio_checkpoint_locked(
            session, scope, row, _held0056=held
        )
        assert local.known_flat is True
        saved = await session.get(lineage_fixture.Lineage, lineage.lineage_sha)
        assert saved is not None
        saved_lineage = decode(saved.lineage_json.encode("utf-8"))
        assert (saved.control_revision, saved.control_event_sha256) == (
            state.revision,
            event,
        )
        chain = await journal._read_chain_locked(
            session, scope, saved.current_capture_id
        )
        reference = observed.source_reference(chain)
        assert (
            observed.reference_document(reference) == saved_lineage["source_reference"]
        )

    # Replay actual retained raw data and keep the original earliest V7 EOF.
    sampled = datetime.now(UTC)
    replay = current.verify_current_account_sources(
        chain,
        reference=reference,
        scope=scope,
        validated_at=sampled,
        expected_policy_sha256=current.V7_POLICY_SHA256,
    )
    current_data = decode(replay.receipt_json)
    assert current_data["observed_flat"] is True and replay.execution_authority is False
    coverage = current_data["algo_type_coverage"]
    assert coverage["all_eight_terminal_chains_replayed"] is True
    assert len(coverage["terminal_receipt_sha256s"]) == 8
    assert all(count == 0 for count in current_data["inventory_row_counts"].values())
    packet = lineage_fixture.seed.lifecycle._packet(chain, reference)
    captured = execution_mode.derive_captured_execution_mode_v1(
        packet,
        expected_plan_sha256=reference.plan_sha256,
        expected_packet_sha256=reference.packet_sha256,
    )
    instrument, configured = "BTC-USDT-SWAP", 3
    execution = execution_mode.select_captured_isolated_execution_v1(
        captured,
        instrument_id=instrument,
        direction="long",
        requested_leverage=configured,
    )
    assert execution.position_mode == "net_mode"
    assert (
        execution.observation.margin_mode == "isolated"
        and execution.leverage == configured
    )

    request = canonical(
        {"instId": instrument, "lever": str(target), "mgnMode": "isolated"}
    )
    no_authority = {"execution_authority": False, "order_retry_authority": False}
    # The repository receives a declared plan handoff. It does not qualify a signal.
    plan = canonical(
        {
            "schema_version": "ctcc.native_flat_leverage_configuration.plan.v1",
            "action": "NO_CHANGE" if target == configured else "SET_LEVERAGE",
            "position_mode": execution.position_mode,
            "configured_leverage": int(execution.leverage),
            "target_leverage": target,
            "request_sha256": sha(request),
            "source_execution_receipt_sha256": execution.receipt_sha256,
            "account_complete": False,
            **no_authority,
        }
    )
    source_receipt = canonical(
        {
            "schema_version": "ctcc.native_flat_leverage_source.v1",
            "scope": [scope.environment, scope.account_id, scope.settlement_currency],
            "current_lineage_sha256": lineage.lineage_sha,
            "current_lineage_json": saved.lineage_json,
            "current_reference": observed.reference_document(reference),
            "current_bundle_sha256": saved_lineage["source_bundle_sha256"],
            "configuration_plan_sha256": sha(plan),
            "current_receipt_json": replay.receipt_json.decode("utf-8"),
            "local_checkpoint_json": local.document_json.decode("utf-8"),
            "account_revision_issued": False,
            "account_complete": False,
            **no_authority,
        }
    )
    freshness_deadline = datetime.fromisoformat(
        current_data["observation_interval"]["earliest_body_exhausted_at"]
    ) + timedelta(seconds=30)
    deadline = min(state.lease_until, lineage.expires, freshness_deadline)
    assert sampled < deadline and state.arm_request_id is state.arm_expires_at is None
    intent = canonical(
        {
            "schema_version": "ctcc.native_leverage_configuration.intent.v1",
            "scope": [scope.environment, scope.account_id, scope.settlement_currency],
            "account_revision": 0,
            "previous_ledger_revision": 0,
            "ledger_revision": 1,
            "claims_sha256": None,
            "control_revision": state.revision,
            "control_event_sha256": event,
            "owner_sha256": state.owner_sha256,
            "owner_epoch": state.owner_epoch,
            "source_sha256": sha(source_receipt),
            "plan_sha256": sha(plan),
            "request_sha256": sha(request),
            "original_expires_at": deadline.isoformat(),
            **no_authority,
        }
    )
    context = SimpleNamespace(
        owned_database=(selected, roles),
        source_view=SimpleNamespace(
            session_factory=factory,
            scope=scope,
            control_state=state,
            control_event_sha256=event,
            source_receipt_json=source_receipt,
            original_expires_at=deadline,
            plan=SimpleNamespace(
                request_json=request, receipt_json=plan, receipt_sha256=sha(plan)
            ),
        ),
        scope_json=scope_json,
        sampled_at=sampled,
        expected_control_state=state,
        expected_control_event_sha256=event,
    )
    return context, intent, saved_lineage


async def _flat_configuration_release(monkeypatch, context, owner_token):
    selected, roles = context.owned_database
    source = context.source_view
    state = {
        "configuration_binding": object(),
        "control": {
            "factory": selected.writer_factory,
            "scope": source.control_state.scope,
            "ledger_scope": source.scope,
            "db0056_factories": selected,
            "db0056_roles": roles,
            "custody_original_factory": selected.custody_factory,
        },
    }
    stamp = native._stamp_v6()
    record = {
        "state": state,
        "inputs": SimpleNamespace(owned_database=context.owned_database),
        "started": stamp,
        "last": stamp,
        "budget_ns": 5_000_000_000,
        "control_reads": [],
        "expected_scope_json": context.scope_json,
    }

    def replay_cleanup(binding, *, key):
        assert binding is state["configuration_binding"] and key is actor._SOURCE_KEY_V1
        return state

    repository = DemoControlRepository0056V1(
        selected,
        roles=roles,
        scope=source.control_state.scope,
        clock=lambda: datetime.now(UTC),
        profile=profiles.DB0058,
    )
    with monkeypatch.context() as handoff:
        handoff.setattr(flat, "_negative_context_v1", replay_cleanup)
        before = await flat._configuration_control_read_v1(record)
        original = source.control_state
        assert before[:2] == (original, source.control_event_sha256)
        assert (
            native._filled_cleanup_control_kind_v12(
                before[0], original.owner_sha256, original.owner_epoch, before[2][9]
            )
            == "release_required"
        )
        released = await repository.change(
            original.scope,
            owner_token=owner_token,
            owner_epoch=original.owner_epoch,
            expected_revision=original.revision,
            action="release",
            command_id="4" * 64,
        )
        after = await flat._configuration_control_read_v1(record)
    assert before[5] is not after[5] and before[2][8] != after[2][8]
    assert before[2][:7] == after[2][:7] and before[2][9] <= after[2][9]
    assert before[3:5] == after[3:5]
    assert after[:2] == (released.state, released.event_sha256)
    assert released.state.revision == original.revision + 1
    assert released.state.arm_request_id is released.state.arm_expires_at is None
    assert released.state.pins == original.pins
    assert released.state.emergency_stop is original.emergency_stop is False
    assert (
        native._filled_cleanup_control_kind_v12(
            after[0], original.owner_sha256, original.owner_epoch, after[2][9]
        )
        == "own_expired"
    )
    clearance = canonical(
        {
            "component": "ctcc.actual0058_configuration_control_release_fixture.v1",
            "before": flat._configuration_control_document_v1(before),
            "after": flat._configuration_control_document_v1(after),
        }
    )
    return released, clearance


async def _set_leverage_through_held_fixture(binding, context):
    """Use real held SQL and Root lock/response primitives with an in-memory venue."""
    source = context.source_view
    method, path = "POST", "/api/v5/account/set-leverage"
    transport_key = root._LEVERAGE_CONFIGURATION_KEY_V1
    response_key = actor._ROOT_RESPONSE_KEY_V1
    scope = source.control_state.scope
    root_context = actor.contracts.NativeLeverageConfigurationTransportContextV1(
        None,
        source.scope,
        source.session_factory,
        None,
        "fixture",
        source.control_state.pins.credential_session_sha256,
        source.original_expires_at,
        0,
        None,
        context.intent_id,
    )
    view = actor.contracts.NativeLeverageConfigurationTransportViewV1(
        binding,
        root_context,
        context.intent_id,
        context.attempt_id,
        source.plan.request_json,
        sha(source.plan.request_json),
        context.intent_row_json,
        context.attempt_row_json,
        source.source_receipt_json,
        source.plan.receipt_json,
        context.scope_json,
        object(),
    )
    snapshot = {
        "control": {
            "scope": scope,
            "observation": SimpleNamespace(
                state=source.control_state,
                event_sha256=source.control_event_sha256,
            ),
        }
    }
    source.source_state = snapshot
    state = {
        "binding": binding,
        "view": view,
        "source": source,
        "transport": {"root_phase": "ROOT_RETAINED"},
        "phase": "MOVED",
        "lock": None,
        "owned_database": context.owned_database,
        "scope_json": context.scope_json,
        "intent_id": context.intent_id,
        "intent_row_json": context.intent_row_json,
        "attempt_row_json": context.attempt_row_json,
        "result_row_json": context.result_row_json,
        "request_json": view.request_json,
    }
    receipts, observed, requests = {}, {}, []

    def check(actual):
        assert actual is binding and state["phase"] == "MOVED"
        assert datetime.now(UTC) < source.original_expires_at
        return state

    def check_source(actual):
        assert actual is snapshot and state["source"] is source
        check(binding)
        return native._stamp_v6()

    # Foreign namespaces exercise the original code without registering a fake
    # Source capability or patching any installed native transport guard.
    source_holder = foreign_primitive_v1(
        flat._held_configuration_checkpoint.__wrapped__, {"_check": check_source}
    )
    source_api = SimpleNamespace(
        _check=check_source,
        _held_configuration_checkpoint=asynccontextmanager(source_holder),
    )
    prepare = foreign_primitive_v1(
        actor._prepare_configuration_transport_transaction, {"_check": check}
    )
    physical = foreign_primitive_v1(
        actor._check_native_leverage_configuration_physical_v1, {"_check": check}
    )
    driver_globals = {
        "_check": check,
        "source": source_api,
        "_prepare_configuration_transport_transaction": prepare,
        "_NATIVE_GUARD": lambda: check(binding),
        "_check_native_leverage_configuration_physical_v1": physical,
    }
    held_transport = asynccontextmanager(
        foreign_primitive_v1(
            actor._hold_native_leverage_configuration_transport_v1, driver_globals
        )
    )
    lock = foreign_primitive_v1(
        actor._lock_native_leverage_configuration_v1, driver_globals
    )
    functions = {
        "_lock_native_leverage_configuration_v1": lock,
        "_check_native_leverage_configuration_physical_v1": physical,
    }

    def fixture_record(actual):
        assert actual is record and state["binding"] is binding
        return actual

    root_globals = {
        "_root": lambda: root,
        "_function": functions.__getitem__,
        "_context": fixture_record,
        "live_v1": lambda actual: (
            check(actual["binding"])["view"],
            root_context,
            None,
        ),
        "_api": lambda: (None, None, (None, response_key)),
        "_OBSERVED": observed,
        "_RESPONSES": receipts,
    }
    require_lock = foreign_primitive_v1(
        root_configuration.require_lock_v1, root_globals
    )
    root_globals["require_lock_v1"] = require_lock
    accept = foreign_primitive_v1(root_configuration._accept_lock_v1, root_globals)
    root_globals["_accept_lock_v1"] = accept
    final_lock = foreign_primitive_v1(
        root_configuration.lock_after_tls_v1, root_globals
    )
    capture_response = foreign_primitive_v1(
        root_configuration._mint_response_v1, root_globals
    )
    require_response = foreign_primitive_v1(
        root_configuration._response_v1, root_globals
    )
    root_globals["_response_v1"] = require_response
    take_response = foreign_primitive_v1(
        root_configuration._take_native_leverage_configuration_response_v1, root_globals
    )
    response_scan = foreign_primitive_v1(
        actor._response_receipt_v1, {"_source_scan": lambda _state, _body: None}
    )
    journal = transport._ResponseDataJournalV2()
    async with source.session_factory() as session, session.begin():
        record = {
            "binding": binding,
            "state": state["transport"],
            "view": view,
            "received": journal,
            "session": session,
        }
        async with held_transport(binding, session, key=transport_key):
            first = await lock(binding, session, key=transport_key)
            accept(record, first, None)
            own_journal = await _read_local_configuration_journal(
                session, scope.account_id
            )
            (pending,) = own_journal.pending_leverage_configurations
            assert (
                own_journal.unresolved_other == 1
                and own_journal.execution_authority is False
            )
            assert (pending.intent_id, pending.phase, pending.instrument_id) == (
                context.intent_id,
                "attempted",
                "BTC-USDT-SWAP",
            )
            assert pending.original_expires_at == source.original_expires_at
            foreign_journal = await _read_local_configuration_journal(session, "730459")
            assert foreign_journal.pending_leverage_configurations == ()
            assert foreign_journal.unresolved_other == 0
            # Mock TLS terminates here. The second lock and negative shared
            # control read are the real SQL checks before the one mock send.
            await final_lock(record)
            last = record["configuration_locked"]
            assert last.database_metadata[:9] == first.database_metadata[:9]
            assert last.database_metadata[8] not in (
                decode(view.intent_row_json)["db_transaction_id"],
                decode(view.attempt_row_json)["db_transaction_id"],
            )
            assert (
                await DemoAutomationRepository.read_native_write_control_in_transaction(
                    session, expected_revision=1
                )
                == 1
            )
            assert require_lock(record) is view
            request = root_configuration._request_document(view)
            assert (method, path) == ("POST", root_configuration.PATH)
            assert request == {
                "instId": "BTC-USDT-SWAP",
                "lever": "5",
                "mgnMode": "isolated",
            }
            requests.append((method, path, canonical(request)))
            returned = canonical(
                {"code": "0", "data": [{**request, "lever": "5.0", "posSide": "net"}]}
            )
            journal.retain_headers(200, ((b"content-type", b"application/json"),))
            journal.retain_body(returned)
            journal.retain_eof()
            assert require_lock(record) is view

    assert requests == [(method, path, view.request_json)]
    assert not session.in_transaction() and not last.root_transaction.is_active
    assert last.connection.get_transaction() is None
    record.update(driver_finished=True, unlocked=True)
    response = capture_response(record)
    receipt = take_response(response, key=response_key)
    with pytest.raises(
        ValueError, match="native_leverage_configuration_transport_unavailable"
    ):
        take_response(response, key=response_key)
    assert response.exchange_code == "0" and response.response_sha256 == sha(returned)
    assert response.execution_authority is response.order_retry_authority is False
    return response_scan(state, receipt), datetime.now(UTC)


async def _read_local_configuration_journal(session, uid):
    raw = dict(
        (await session.execute(journal_readout._QUERY, {"uid": uid, "limit": 20}))
        .mappings()
        .one()
    )
    return journal_readout._readout(raw, uid=uid, head="0058", limit=20, version="2")


async def _fresh_set_leverage_readback(monkeypatch, source, ack_at):
    """Replay a distinct V7 account read with only the isolated leverage changed."""
    seed = lineage_fixture.seed
    wire = seed.wire_fixture
    stamp = datetime.now(UTC) + timedelta(milliseconds=1)
    anchor = stamp.replace(microsecond=stamp.microsecond // 1000 * 1000)
    assert anchor >= ack_at
    offset = int((anchor - seed.NOW).total_seconds() * 1000)
    pages = seed._shift_declared_source(wire.empty_v7_pages(), offset)
    pages["leverage_isolated"] = [[wire.row("leverage_isolated", lever="5")]]
    original = decode(source.source_receipt_json)["current_reference"]
    with monkeypatch.context() as ingress:
        ingress.setattr(wire, "NOW", anchor)
        chain, harness = await wire.recorded_v7(
            ingress,
            pages=pages,
            offset_seconds=0,
            plan_changes={
                "plan_id": "configuration-readback-" + uuid4().hex,
                "created_at": anchor,
                "history_start": anchor - timedelta(days=7),
                "history_end": anchor - timedelta(seconds=1),
                "session_binding_id": "c" * 64,
            },
        )
    assert harness.requests and all(
        request.method == "GET" for request in harness.requests
    )
    reference = observed.source_reference(chain)
    assert reference.capture_id != original["capture_id"]
    assert reference.session_binding_sha256 == original["session_binding_sha256"]
    packet = seed.lifecycle._packet(chain, reference)
    assert packet.observations[0].request_started_at >= ack_at
    cutoff = max(packet.completed_at, *(entry.readback_at for entry in chain))
    wait = (cutoff - datetime.now(UTC)).total_seconds()
    assert wait < 1
    if wait > 0:
        await asyncio.sleep(wait)
    replay = current.verify_current_account_sources(
        chain,
        reference=reference,
        scope=source.scope,
        validated_at=datetime.now(UTC),
        expected_policy_sha256=current.V7_POLICY_SHA256,
    )
    assert decode(replay.receipt_json)["observed_flat"] is True
    captured = execution_mode.derive_captured_execution_mode_v1(
        packet,
        expected_plan_sha256=reference.plan_sha256,
        expected_packet_sha256=reference.packet_sha256,
    )
    selected = execution_mode.select_captured_isolated_execution_v1(
        captured,
        instrument_id="BTC-USDT-SWAP",
        direction="long",
        requested_leverage=5,
    )
    assert selected.position_mode == "net_mode" and selected.leverage == 5
    return canonical(
        {
            "component": "ctcc.actual0058_configuration_v7_get_fixture.v1",
            "original_source_receipt_sha256": sha(source.source_receipt_json),
            "current_reference": observed.reference_document(reference),
            "current_receipt_json": replay.receipt_json.decode("utf-8"),
            "selected_execution_receipt_sha256": selected.receipt_sha256,
            "request_sha256": sha(source.plan.request_json),
            "target_leverage": 5,
            "execution_authority": False,
            "order_retry_authority": False,
        }
    )


async def test_actual0058_no_change_configuration_commit_and_negative_cleanup(
    _actual58_demo_lab, monkeypatch
):
    """Guarded PG commits with synthetic ingress and actor handoffs, no venue I/O."""
    owner, selected, names = _actual58_demo_lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    assert native._source_bootstrap_marker_v6() is None
    lineage, owner_token = await _flat_configuration_lineage(
        monkeypatch, owner, selected
    )
    context, intent, lineage_data = await _flat_configuration_context(
        selected, roles, lineage
    )
    binding = object()
    key = actor._REPOSITORY_KEY_V1

    def replay_repository(actual, *, key):
        assert actual is binding and key is configuration._SOURCE_KEY_V1
        context.sampled_at = datetime.now(UTC)
        return context

    with monkeypatch.context() as handoff:
        handoff.setattr(
            actor,
            "_replay_native_leverage_configuration_repository_v1",
            replay_repository,
        )
        intent_cap = await configuration.insert_configuration_intent_v1(
            binding, intent, key=key
        )
        prepared = await configuration.read_configuration_commit_v1(intent_cap, key=key)
        saved_intent = decode(prepared.intent_row_json)
        assert saved_intent["phase"] == "prepared"
        assert saved_intent["core_json"].encode("utf-8") == intent
        assert (
            saved_intent["source_json"].encode("utf-8")
            == context.source_view.source_receipt_json
        )
        assert prepared.attempt_row_json is prepared.result_row_json is None
        assert decode(prepared.scope_json)["ledger_revision"] == 1

        context.scope_json = prepared.scope_json
        released, clearance = await _flat_configuration_release(
            monkeypatch, context, owner_token
        )
        context.expected_control_state = released.state
        context.expected_control_event_sha256 = released.event_sha256
        context.intent_id = sha(intent)
        context.intent_row_json = prepared.intent_row_json
        context.attempt_id = context.attempt_row_json = context.result_row_json = None
        context.database_phase, context.result_sequence = "prepared", 0
        result = canonical(
            {
                "schema_version": "ctcc.native_leverage_configuration.result.v1",
                "intent_id": context.intent_id,
                "attempt_id": None,
                "request_sha256": saved_intent["request_sha256"],
                "classification": "no_change",
                "previous_phase": "prepared",
                "result_sequence": 1,
                "account_revision": 0,
                "previous_ledger_revision": 1,
                "ledger_revision": 2,
                "execution_authority": False,
                "order_retry_authority": False,
                "source_cleanup_receipt_json": clearance.decode("utf-8"),
                "root_cleanup_receipt_json": canonical(
                    [
                        "ctcc.native_leverage_configuration.root_not_created.v1",
                        context.intent_id,
                        sha(intent),
                        sha(clearance),
                    ]
                ).decode("utf-8"),
            }
        )
        result_cap = await configuration.append_configuration_result_v1(
            binding, result, key=key
        )
        completed = await configuration.read_configuration_commit_v1(
            result_cap, key=key
        )
        assert completed.attempt_row_json is None
        updated = decode(completed.intent_row_json)
        assert updated == {
            **saved_intent,
            "phase": "no_change",
            "latest_result_sequence": 1,
        }
        assert (
            decode(completed.result_row_json)["result_json"].encode("utf-8") == result
        )
        configuration._compact_configuration_commits_v1(
            binding, (intent_cap, result_cap), (prepared, completed), key=key
        )

    transactions = (
        prepared.write_metadata,
        prepared.read_metadata,
        completed.write_metadata,
        completed.read_metadata,
    )
    assert {meta[0] for meta in transactions} == {names[0]}
    assert {meta[3] for meta in transactions} == {lineage_data["db_role_oid"]}
    assert (
        len({meta[8] for meta in transactions} | {lineage_data["db_transaction_id"]})
        == 5
    )
    assert lineage_fixture.seed._now() >= transactions[-1][9] >= transactions[0][9]
    await _assert_flat_configuration_after_commit(
        selected,
        roles,
        lineage.scope,
        released,
        ledger_revision=2,
        attempts=0,
        results=1,
    )


async def test_actual0058_set_leverage_commit_attempt_verified_and_settled(
    _actual58_demo_lab, monkeypatch
):
    """Exercise SET_LEVERAGE durability against isolated PG and a mock venue."""
    owner, selected, names = _actual58_demo_lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    assert native._source_bootstrap_marker_v6() is None
    lineage, owner_token = await _flat_configuration_lineage(
        monkeypatch, owner, selected
    )
    context, intent, lineage_data = await _flat_configuration_context(
        selected, roles, lineage, target=5
    )
    binding = object()
    key = actor._REPOSITORY_KEY_V1
    commits, readbacks = [], []

    def replay_repository(actual, *, key):
        assert actual is binding and key is configuration._SOURCE_KEY_V1
        context.sampled_at = datetime.now(UTC)
        return context

    async def persist(insert, raw, *, phase, ledger_revision):
        capability = await insert(binding, raw, key=key)
        readback = await configuration.read_configuration_commit_v1(capability, key=key)
        assert configuration._replay_configuration_readback_v1(readback, key=key) == (
            binding,
            readback,
        )
        saved_intent, scope = (
            decode(readback.intent_row_json),
            decode(readback.scope_json),
        )
        assert saved_intent["phase"] == phase and saved_intent["intent_id"] == sha(
            intent
        )
        assert saved_intent["core_json"].encode("utf-8") == intent
        assert (
            saved_intent["request_json"].encode("utf-8")
            == context.source_view.plan.request_json
        )
        assert (
            saved_intent["source_json"].encode("utf-8")
            == context.source_view.source_receipt_json
        )
        assert (
            scope["account_revision"] == 0
            and scope["ledger_revision"] == ledger_revision
        )
        assert scope["claims_json"] is scope["claims_sha256"] is None
        context.scope_json = readback.scope_json
        context.intent_id = saved_intent["intent_id"]
        context.intent_row_json = readback.intent_row_json
        context.attempt_row_json = readback.attempt_row_json
        context.attempt_id = (
            None
            if readback.attempt_row_json is None
            else decode(readback.attempt_row_json)["attempt_id"]
        )
        context.result_row_json = readback.result_row_json
        context.database_phase = phase
        context.result_sequence = saved_intent["latest_result_sequence"]
        commits.append(capability)
        readbacks.append(readback)
        return readback

    with monkeypatch.context() as handoff:
        handoff.setattr(
            actor,
            "_replay_native_leverage_configuration_repository_v1",
            replay_repository,
        )
        prepared = await persist(
            configuration.insert_configuration_intent_v1,
            intent,
            phase="prepared",
            ledger_revision=1,
        )
        assert prepared.attempt_row_json is prepared.result_row_json is None
        attempt = canonical(
            {
                "schema_version": "ctcc.native_leverage_configuration.attempt.v1",
                "intent_id": context.intent_id,
                "request_sha256": sha(context.source_view.plan.request_json),
                "account_revision": 0,
                "previous_ledger_revision": 1,
                "ledger_revision": 2,
                "execution_authority": False,
                "order_retry_authority": False,
            }
        )
        attempted = await persist(
            configuration.insert_configuration_attempt_v1,
            attempt,
            phase="attempted",
            ledger_revision=2,
        )
        attempt_row = decode(attempted.attempt_row_json)
        assert attempt_row["attempt_id"] == sha(attempt)
        assert attempt_row["attempt_json"].encode("utf-8") == attempt
        assert attempted.result_row_json is None

        response, ack_at = await _set_leverage_through_held_fixture(binding, context)
        signed_readback = await _fresh_set_leverage_readback(
            monkeypatch, context.source_view, ack_at
        )
        component_result = foreign_primitive_v1(
            actor._result_document_v1, {"_source_scan": lambda _state, _body: None}
        )
        result_scope = dict(
            vars(context), request_json=context.source_view.plan.request_json
        )
        verified = component_result(
            result_scope,
            "verified",
            {
                "root_response_receipt_json": response.decode("utf-8"),
                "signed_readback_json": signed_readback.decode("utf-8"),
            },
        )
        first_result = await persist(
            configuration.append_configuration_result_v1,
            verified,
            phase="verified",
            ledger_revision=3,
        )
        verified_row = decode(first_result.result_row_json)
        assert verified_row["result_id"] == sha(verified)
        assert verified_row["result_json"].encode("utf-8") == verified
        assert first_result.attempt_row_json == attempted.attempt_row_json

        released, clearance = await _flat_configuration_release(
            monkeypatch, context, owner_token
        )
        context.expected_control_state = released.state
        context.expected_control_event_sha256 = released.event_sha256
        result_scope = dict(
            vars(context), request_json=context.source_view.plan.request_json
        )
        settled = component_result(
            result_scope,
            "settled",
            {
                "source_cleanup_receipt_json": clearance.decode("utf-8"),
                "root_cleanup_receipt_json": canonical(
                    {
                        "component": "ctcc.actual0058_configuration_mock_transport_closed.v1",
                        "response_receipt_sha256": sha(response),
                        "readback_fixture_sha256": sha(signed_readback),
                    }
                ).decode("utf-8"),
                "verified_result_id": verified_row["result_id"],
            },
        )
        final = await persist(
            configuration.append_configuration_result_v1,
            settled,
            phase="settled",
            ledger_revision=4,
        )
        settled_row = decode(final.result_row_json)
        assert settled_row["result_json"].encode("utf-8") == settled
        assert settled_row["attempt_id"] == context.attempt_id
        assert (
            settled_row["result_sequence"] == 2
            and settled_row["previous_phase"] == "verified"
        )
        assert final.attempt_row_json == attempted.attempt_row_json
        configuration._compact_configuration_commits_v1(
            binding, tuple(commits), tuple(readbacks), key=key
        )
        with pytest.raises(ValueError):
            configuration._replay_configuration_readback_v1(final, key=key)

    metadata = [
        meta
        for readback in readbacks
        for meta in (readback.write_metadata, readback.read_metadata)
    ]
    assert {meta[0] for meta in metadata} == {names[0]}
    assert {meta[3] for meta in metadata} == {lineage_data["db_role_oid"]}
    assert (
        len({meta[8] for meta in metadata} | {lineage_data["db_transaction_id"]}) == 9
    )
    assert [meta[9] for meta in metadata] == sorted(meta[9] for meta in metadata)
    await _assert_flat_configuration_after_commit(
        selected,
        roles,
        lineage.scope,
        released,
        ledger_revision=4,
        attempts=1,
        results=2,
    )


async def _assert_flat_configuration_after_commit(
    selected, roles, scope, released, *, ledger_revision, attempts, results
):
    factory = selected.writer_factory
    ledger = QualificationLedgerRepository(factory, clock=lambda: datetime.now(UTC))
    async with (
        factory() as session,
        session.begin(),
        checkpoint.held_qualification_checkpoint_0056_v1(
            selected, session, released.state.scope, roles=roles
        ) as held,
    ):
        row = await ledger._locked(session, scope)
        bootstrap = await ledger._bootstrap_checkpoint(
            session, scope, row, _held0056=held
        )
        assert (
            bootstrap.state.account_revision == 0
            and bootstrap.state.ledger_revision == ledger_revision
        )
        assert (
            row.claims_json is row.claims_sha256 is None and not bootstrap.state.active
        )
        local = await ledger._read_portfolio_checkpoint_locked(
            session, scope, row, _held0056=held
        )
        assert local.known_flat is True
        assert await held.recheck_control() == (released.state, released.event_sha256)
        current_journal = await _read_local_configuration_journal(
            session, scope.account_id
        )
        assert current_journal.pending_leverage_configurations == ()
        assert current_journal.unresolved_other == 0
        assert (
            await session.scalar(
                text(
                    "SELECT public.qualification_leverage_configuration_blocked_v55('demo', :uid)"
                ),
                {"uid": scope.account_id},
            )
            is False
        )
        for table, expected in (
            (configuration_schema.INTENT_TABLE, 1),
            (configuration_schema.ATTEMPT_TABLE, attempts),
            (configuration_schema.RESULT_TABLE, results),
            ("qualification_reservations", 0),
            ("qualification_submission_outcomes", 0),
            ("demo_collector_issued_account_revisions", 0),
        ):
            assert (
                await session.scalar(text(f"SELECT count(*) FROM public.{table}"))
                == expected
            )


async def _prepare_cold_configuration(monkeypatch, context, intent):
    binding = object()
    key = actor._REPOSITORY_KEY_V1

    def replay(actual, *, key):
        assert actual is binding and key is configuration._SOURCE_KEY_V1
        context.sampled_at = datetime.now(UTC)
        return context

    with monkeypatch.context() as process:
        process.setattr(
            actor, "_replay_native_leverage_configuration_repository_v1", replay
        )
        process.setattr(configuration, "_EVENTS", {})
        process.setattr(configuration, "_READBACKS", {})
        committed = await configuration.insert_configuration_intent_v1(
            binding, intent, key=key
        )
        prepared = await configuration.read_configuration_commit_v1(committed, key=key)
        assert configuration._replay_configuration_readback_v1(prepared, key=key) == (
            binding,
            prepared,
        )
        assert prepared.attempt_row_json is prepared.result_row_json is None
        assert prepared.write_metadata[8] != prepared.read_metadata[8]
    return prepared


async def _cold_configuration_database_expiry(owner, deadline):
    clock = text("SELECT pg_catalog.clock_timestamp()")
    async with owner.connect() as connection:
        now = await connection.scalar(clock)
        remaining = (deadline - now).total_seconds()
        assert remaining <= control.LEASE_SECONDS
        await asyncio.sleep(max(0, remaining) + 0.05)
        assert await connection.scalar(clock) > deadline


def _deny_cold_configuration_downgrade(connection, script):
    context = MigrationContext.configure(
        connection, opts={"fn": lambda heads, _: script._downgrade_revs("0060", heads)}
    )
    assert context.get_current_heads() == ("0061",)
    with Operations.context(context), context.begin_transaction():
        context.run_migrations()


async def _cold_configuration_storage(connection):
    intent = (
        (
            await connection.execute(
                text(f"SELECT * FROM public.{configuration_schema.INTENT_TABLE}")
            )
        )
        .mappings()
        .one()
    )
    result = (
        (
            await connection.execute(
                text(f"SELECT * FROM public.{configuration_schema.RESULT_TABLE}")
            )
        )
        .mappings()
        .one_or_none()
    )
    for table in (
        configuration_schema.ATTEMPT_TABLE,
        "qualification_reservations",
        "qualification_submission_outcomes",
        "demo_collector_issued_account_revisions",
        "native_live_reservations_v1",
        "okx_demo_order_state",
        "okx_demo_algo_order_state",
        "okx_demo_position_state",
    ):
        assert (
            await connection.scalar(text(f"SELECT count(*) FROM public.{table}")) == 0
        )
    return (
        decode(configuration._row(dict(intent), configuration._INTENT_NAMES)),
        None
        if result is None
        else decode(configuration._row(dict(result), configuration._RESULT_NAMES)),
    )


async def _upgrade_retained_cold_configuration(owner, names, owner61):
    from scripts import native_owner_upgrade_0059_v1 as owner59

    old = owner59.owner_tools.old
    script = owner61._script()
    async with owner.begin() as connection:
        for sql in old._READBACK_SETTINGS:
            await connection.exec_driver_sql(sql)
        actual = tuple((await connection.execute(owner59.route._PROFILE_SQL)).one())
        role_oids = tuple(
            [
                await connection.scalar(
                    text(
                        "SELECT oid::bigint FROM pg_catalog.pg_roles WHERE rolname=:name"
                    ),
                    {"name": name},
                )
                for name in names
            ]
        )
    assert actual[2].startswith("ctcc_demo58_") and owner.url.password is None
    assert actual[7] is True and actual[9:11] == ("on", "0058")
    # This operates on the reviewed graph inside the disposable lab only. The
    # owner CLI additionally verifies an external archive and separate consent.
    pins = owner61.OwnerProfileUpgrade0061PinsV1(
        "a" * 40,
        "b" * 40,
        "c" * 64,
        owner59.route.OwnerRoutePinsV1(
            sha((ROOT / "MANIFEST.sha256").read_bytes()),
            os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256"],
            sha(actual[11].encode("ascii")),
            owner.url.host,
            owner.url.port or 5432,
            actual[2],
            actual[0],
            actual[5],
            actual[4],
            "0058",
        ),
        names,
        role_oids,
    )
    before = await owner61._observe(owner, pins, script)
    assert before["head"] == "0058" and before["retained_prepared_count"] == 1
    async with old._marker_checked_v2(owner, pins) as connection:
        baseline, old_result = await _cold_configuration_storage(connection)
        assert old_result is None and baseline["phase"] == "prepared"
    installed = await owner61._commit_once(owner, pins, script, before)
    assert installed["head"] == "0061"
    assert installed["retained_prepared_count"] == 1
    assert installed["retained_prepared_sha256"] == before["retained_prepared_sha256"]
    assert (
        installed["retained_uncertain_count"] == before["retained_uncertain_count"] == 0
    )
    installed_pins = replace(pins, route=replace(pins.route, database_head="0061"))
    assert await owner61._observe(owner, installed_pins, script) == installed
    async with old._marker_checked_v2(owner, installed_pins) as connection:
        assert await _cold_configuration_storage(connection) == (baseline, None)
    return script, pins, baseline


async def test_actual0058_prepared_leverage_cold_recovery_at_0061(
    _actual58_demo_lab, monkeypatch
):
    """Persist under 0058, abandon process handles, restore only the no-send ledger."""
    from scripts import native_owner_upgrade_0061_v1 as owner61
    from tests.integration import (
        native_demo_configuration_process_restart_0061_pg as recovery,
    )

    owner, selected, names = _actual58_demo_lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    lineage, _ = await _flat_configuration_lineage(monkeypatch, owner, selected)
    context, intent, lineage_data = await _flat_configuration_context(
        selected, roles, lineage, target=5
    )
    prepared = await _prepare_cold_configuration(monkeypatch, context, intent)
    scope, intent_id = lineage.scope, sha(intent)
    saved = decode(prepared.intent_row_json)
    original = context.source_view.control_state
    assert saved["intent_id"] == intent_id and saved["phase"] == "prepared"
    assert saved["db_role_oid"] == lineage_data["db_role_oid"]

    repository = DemoControlRepository0056V1(
        selected,
        roles=roles,
        scope=original.scope,
        clock=lambda: datetime.now(UTC),
        profile=profiles.DB0058,
    )
    stopped = await repository.latch_stop(original.scope, command_id="9" * 64)
    assert stopped.state.emergency_stop is True
    assert stopped.state.revision == original.revision + 1
    assert stopped.state.arm_request_id is stopped.state.arm_expires_at is None
    assert stopped.state.owner_sha256 == original.owner_sha256
    assert stopped.state.owner_epoch == original.owner_epoch
    assert (
        await DemoAutomationRepository(selected.writer_factory).latch_emergency_stop(
            "isolated_prepared_configuration_restart"
        )
        == 2
    )
    await _cold_configuration_database_expiry(
        owner, max(context.source_view.original_expires_at, stopped.state.lease_until)
    )

    script, pins, retained = await _upgrade_retained_cold_configuration(
        owner, names, owner61
    )
    assert retained == saved
    operational_graph = await recovery._refuse_pending_operational_migration(
        owner, saved
    )
    with pytest.raises(cold.NativeLeverageColdConfigurationRefused):
        await cold.reconcile_expired_prepared_leverage_configuration_0061_v1(
            selected, roles, scope, intent_id
        )
    cold_roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0061
    )
    assert cold_roles.observation.database_head == "0061"
    assert cold_roles.startup_admission is cold_roles.execution_authority is False
    assert saved["db_role_oid"] == pins.role_oids[0]
    accepted = await cold.reconcile_expired_prepared_leverage_configuration_0061_v1(
        selected, cold_roles, scope, intent_id
    )
    observed = await cold.observe_expired_prepared_leverage_configuration_0061_v1(
        selected, cold_roles, scope, intent_id
    )
    assert accepted.intent_id == observed.intent_id == intent_id
    assert accepted.result_id == observed.result_id
    assert accepted.classification == observed.classification == "not_sent"
    assert accepted.ledger_revision == observed.ledger_revision == 2
    assert (
        accepted.control_event_sha256
        == observed.control_event_sha256
        == stopped.event_sha256
    )
    assert accepted.result_recorded_at == observed.result_recorded_at
    assert accepted.result_recorded_at <= accepted.observed_at <= observed.observed_at
    assert (
        accepted.account_complete
        is accepted.execution_authority
        is accepted.order_retry_authority
        is False
    )
    with pytest.raises(cold.NativeLeverageColdConfigurationRefused):
        await cold.reconcile_expired_prepared_leverage_configuration_0061_v1(
            selected, cold_roles, scope, intent_id
        )
    async with owner.begin() as connection:
        prepared_after, result = await _cold_configuration_storage(connection)
        assert prepared_after == {
            **saved,
            "phase": "not_sent",
            "latest_result_sequence": 1,
        }
        assert result is not None
        assert (result["result_id"], result["attempt_id"], result["db_role_oid"]) == (
            accepted.result_id,
            None,
            saved["db_role_oid"],
        )
        assert result["db_transaction_id"] not in (
            prepared.write_metadata[8],
            prepared.read_metadata[8],
        )
        assert sha(result["result_json"].encode("utf-8")) == accepted.result_id
        assert (
            decode(result["result_json"].encode("utf-8"))["cold_recovery_schema"]
            == cold.schema.COLD_RECOVERY_SCHEMA
        )
        assert (
            await connection.scalar(
                text(
                    "SELECT public.qualification_leverage_configuration_blocked_v55('demo', :uid)"
                ),
                {"uid": scope.account_id},
            )
            is False
        )
    with pytest.raises(
        ValueError, match="configuration61_preserve_cold_recovery_history"
    ):
        async with owner.begin() as connection:
            await connection.run_sync(_deny_cold_configuration_downgrade, script)
    async with owner.begin() as connection:
        assert (
            await connection.scalar(
                text("SELECT version_num FROM public.alembic_version")
            )
            == "0061"
        )
        assert await _cold_configuration_storage(connection) == (prepared_after, result)

    await recovery._assert_operational_migration_roundtrip(
        owner, selected, operational_graph, stopped, prepared_after, result
    )


async def test_actual0058_native_g12_custody_six_sessions_keep_real_head(
    _actual58_demo_lab, monkeypatch, request
):
    """Actual SQL58 custody; declared synthetic owner DATA, no public G12 claim."""
    from scripts.current0058_profile_measurement_v1 import record_custody_if_requested
    from tests.native_g12_custody_component_v1 import (
        exercise_native_custody_component_v1,
    )

    owner, selected, _ = _actual58_demo_lab
    result = await exercise_native_custody_component_v1(
        owner, selected, profile=profiles.DB0058, monkeypatch=monkeypatch
    )
    assert result["database_head"] == "0058"
    assert len(result["stages"]) == 6
    assert {row["database_head"] for row in result["stages"]} == {"0058"}
    # Reopen with no in-memory claim, publication, or execution owner. Keep the
    # report visible even though no qualification reservation was ever made.
    from app.demo_automation import native_g12_evidence_readout_v1 as audit
    from app.domain.source_primitives import canonical, decode, sha
    from app.trade_qualification.g12_invocation_custody import (
        G12InvocationCustodyRepository,
        G12InvocationPublication,
    )
    from tests.integration.test_g12_invocation_custody_repository import (
        _claim,
        _publication,
    )

    uid = "8170058"
    uid_sha = sha(canonical(["demo", uid]))
    repo = G12InvocationCustodyRepository(selected.writer_factory)
    claim = await repo.claim(_claim(uid=uid_sha))
    publication = _publication(claim)
    document = decode(publication.publication_json, 8192)
    document["file_sha256"]["report.json"] = document["report_sha256"]
    raw = canonical(document)
    stored = await repo.publication(
        claim, G12InvocationPublication(claim.invocation_id, raw, sha(raw))
    )
    claim_only = await repo.claim(_claim(uid=uid_sha))
    foreign = await repo.claim(_claim(uid=sha(canonical(["demo", "9170058"]))))

    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    selection = SimpleNamespace(
        factories=selected,
        source_roles_0056=roles,
        scope_config=SimpleNamespace(expected_uid=uid),
    )
    service = SimpleNamespace(
        repository=SimpleNamespace(session_factory=selected.writer_factory)
    )
    rows, _, truncated = await audit._read_held(
        selection, service, profiles.DB0058, None, 1
    )
    assert truncated is True
    assert [row.invocation_id for row in rows] == [claim_only.invocation_id]
    assert rows[0].publication_sha256 is None
    rows, _, truncated = await audit._read_held(
        selection, service, profiles.DB0058, claim.invocation_id, 20
    )
    assert truncated is False
    assert len(rows) == 1 and rows[0].publication_sha256 == stored.publication_sha256
    assert rows[0].report_sha256 == document["report_sha256"]
    rows, _, _ = await audit._read_held(
        selection, service, profiles.DB0058, foreign.invocation_id, 20
    )
    assert rows == ()
    async with owner.connect() as connection:
        assert tuple(
            [
                await connection.scalar(text("SELECT count(*) FROM public." + table))
                for table in (
                    "g12_invocation_claims",
                    "g12_invocation_publications",
                    "qualification_reservations",
                )
            ]
        ) == (4, 2, 0)
    await record_custody_if_requested(result, case=request.node.name)


async def test_actual0058_preledger_release_expires_armed_owner(_actual58_demo_lab):
    """Declared synthetic Arm, genuine durable release and fresh acquisition."""
    from tests.integration import (
        native_demo_configuration_process_restart_0061_pg as recovery,
    )

    owner, selected, _ = _actual58_demo_lab
    await recovery._assert_armed_preledger_release_0058(owner, selected)
