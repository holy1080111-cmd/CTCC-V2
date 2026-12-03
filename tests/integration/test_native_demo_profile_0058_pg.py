"""Actual isolated TLS DB0058 Demo graph; no venue, credential or order.

This case is authored for the explicit hosted lab. Collection is not execution.
It creates a UUID-named disposable database and three roles, grants the unchanged
44-statement Demo plan, and proves the real successor graph and held Control.
"""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.models.demo_automation import DemoAutomationState
from app.database.models.okx_demo import OkxDemoSyncCheckpoint
from app.database.repositories import native_issuer_transaction as issuer
from app.database.repositories import native_leverage_configuration_v55 as configuration
from app.database.repositories import qualification_native_checkpoint_v2 as checkpoint
from app.database.repositories.account_capture_journal import (
    AccountCaptureJournalRepository,
)
from app.database.repositories.demo_control import DemoControlRepository
from app.database.repositories.demo_control_current56_v1 import (
    DemoControlRepository0056V1,
)
from app.database.repositories.public_runtime_bundle_custody import (
    RuntimeBundleCustodyRepository,
)
from app.database.repositories.qualification_ledger import QualificationLedgerRepository
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_leverage_configuration_schema_v55 as configuration_schema
from app.domain import native_protective_hold_schema_v58 as hold
from app.domain.source_primitives import canonical, decode, sha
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
        view = journal._readout(raw, uid=scope.account_id, head="0058", limit=20)
        assert view.total_native == view.unresolved_native == view.unresolved_other == 0
        assert (
            view.entries == ()
            and view.account_complete is view.execution_authority is False
        )

    await record_profile_if_requested(owner, selected, case=request.node.name)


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
                DemoAutomationState(id=1, session_date=now.date()),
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


async def _flat_configuration_context(selected, roles, lineage):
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
    instrument, target = "BTC-USDT-SWAP", 3
    execution = execution_mode.select_captured_isolated_execution_v1(
        captured, instrument_id=instrument, direction="long", requested_leverage=target
    )
    assert execution.position_mode == "net_mode"
    assert (
        execution.observation.margin_mode == "isolated" and execution.leverage == target
    )

    request = canonical(
        {"instId": instrument, "lever": str(target), "mgnMode": "isolated"}
    )
    no_authority = {"execution_authority": False, "order_retry_authority": False}
    # The repository receives a declared plan handoff. It does not qualify a signal.
    plan = canonical(
        {
            "schema_version": "ctcc.native_flat_leverage_configuration.plan.v1",
            "action": "NO_CHANGE",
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

    scope = lineage.scope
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
            and bootstrap.state.ledger_revision == 2
        )
        assert (
            row.claims_json is row.claims_sha256 is None and not bootstrap.state.active
        )
        local = await ledger._read_portfolio_checkpoint_locked(
            session, scope, row, _held0056=held
        )
        assert local.known_flat is True
        assert await held.recheck_control() == (released.state, released.event_sha256)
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
            (configuration_schema.ATTEMPT_TABLE, 0),
            (configuration_schema.RESULT_TABLE, 1),
            ("qualification_reservations", 0),
            ("qualification_submission_outcomes", 0),
            ("demo_collector_issued_account_revisions", 0),
        ):
            assert (
                await session.scalar(text(f"SELECT count(*) FROM public.{table}"))
                == expected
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
    await record_custody_if_requested(result, case=request.node.name)
