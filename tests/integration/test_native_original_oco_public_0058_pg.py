"""Actual isolated TLS protective closure and restart journal mechanics.

Raw venue/qualification ingress is DECLARED SYNTHETIC. No native source owner,
runtime Arm, API, order or real-account acceptance is created. Every actual
public migration, role, source/issuer/intent/journal/closure trigger stays on.
"""

import os
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.models.demo_automation import DemoAutomationState
from app.database.repositories import native_legacy_control_genesis_0056_v1 as genesis
from app.database.repositories import native_postsubmit_v1 as postsubmit
from app.database.repositories import native_protective_hold_v1 as protected
from app.database.repositories.demo_control import DemoControlRepository
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_protective_hold_schema_v58 as hold_schema
from app.domain.source_primitives import canonical, decode, sha
from app.trade_evidence import native_closed_forensics_v55 as forensics
from app.trade_qualification import demo_control as control
from app.trade_qualification import native_postsubmit_reconciliation_v1 as native
from app.trade_qualification import native_reconciliation_facts_v1 as facts
from scripts import native_owner_upgrade_0059_v1 as owner59
from tests.integration.native_public_protective_0058_fixture_v1 import (
    _sessions,
    declared_public_original_oco,
    prepare_public_reservation,
    prepare_public_source,
    wait_until,
)
from tests.integration.test_gate3_fitted_candidate_custody_pg import (
    _isolated_tls_database_config,
)
from tests.integration.test_native_demo_profile_0058_pg import (
    _actual58_demo_lab as _actual58_demo_lab,  # noqa: PLC0414 -- exact isolated fixture registration.
)
from tests.integration.test_native_protective_hold_schema_v58_pg import _upgrade
from tests.unit import test_native_ledger_contracts_v2 as wire_fixture
from tests.unit import test_native_reconciliation_facts_v1 as target_fixture
from tests.unit.test_native_protective_exit_facts_v1 import (
    mutate as mutate_protected_open,
)
from tests.unit.test_native_protective_exit_facts_v1 import (
    protected_open,
)
from tests.unit.test_native_retrospective_oco_facts_v1 import (
    declared_retrospective_records,
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]


def _upgrade59(connection):
    """Install only the explicitly pinned successor after actual physical 0058."""
    from scripts.current0059_migration_pin import successor_migration_config_v1

    assert MigrationContext.configure(connection).get_current_heads() == ("0058",)
    script = ScriptDirectory.from_config(successor_migration_config_v1(ROOT))
    assert script.get_heads() == ["0059"]
    context = MigrationContext.configure(
        connection, opts={"fn": lambda heads, _: script._upgrade_revs("0059", heads)}
    )
    with Operations.context(context), context.begin_transaction():
        context.run_migrations()
    assert MigrationContext.configure(connection).get_current_heads() == ("0059",)


@pytest.fixture
async def _actual59_demo_lab():
    """Disposable TLS PG only; its synthetic venue DATA grants no live authority."""
    url, tls = _isolated_tls_database_config()
    nonce = uuid4().hex[:12]
    database = "ctcc_demo59_" + nonce
    names = tuple("ctcc_demo59_" + label + "_" + nonce for label in ("w", "c", "f"))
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
            await connection.run_sync(_upgrade59)
            for name in names:
                await connection.exec_driver_sql(
                    f'CREATE ROLE "{name}" LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS'
                )
                created_roles.append(name)
                await connection.exec_driver_sql(
                    f'GRANT CONNECT ON DATABASE "{database}" TO "{name}"'
                )
            for grant in profiles.grant_plan(profiles.DB0059, names):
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


@pytest.fixture
def _template(request):
    direction, mode = getattr(request, "param", ("long", "net_mode"))
    declared = wire_fixture.synthetic.__wrapped__(
        SimpleNamespace(param=(direction, mode))
    )
    return target_fixture.target.__wrapped__(declared)


async def _guards(owner):
    async with owner.connect() as connection:
        return tuple(
            (
                await connection.execute(
                    text(
                        "SELECT c.relname,t.tgname,t.tgenabled::text,p.proname,pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(p.prosrc,'UTF8')),'hex') FROM pg_catalog.pg_trigger t JOIN pg_catalog.pg_class c ON c.oid=t.tgrelid JOIN pg_catalog.pg_proc p ON p.oid=t.tgfoid WHERE c.relnamespace='public'::regnamespace AND NOT t.tgisinternal ORDER BY c.relname,t.tgname"
                    )
                )
            ).all()
        )


@pytest.mark.parametrize(
    "_template",
    [
        ("long", "net_mode"),
        ("short", "net_mode"),
        ("long", "long_short_mode"),
        ("short", "long_short_mode"),
    ],
    indirect=True,
)
async def test_actual0058_public_original_oco_closure_and_new_postflat_journal_preserve_lineage(
    monkeypatch, _actual58_demo_lab, _template
):
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    assert roles.observation.database_head == "0058"
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    journal, _ = await prepare_public_reservation(
        selected, item, recorded, issued, source_plan, _template
    )
    original, current, hold = await journal.seed_hold(recorded)
    closed = await journal.close(original, current, hold)
    assert (
        await journal.replay_and_append_after_flat(original, current, closed)
        != closed.write_xid
    )
    await journal.journal_data_readback("reconciled_flat")
    assert await _guards(owner) == before
    assert (
        await observe_restricted_native_roles_0056_witness_v1(
            selected, source=ROOT, profile=profiles.DB0058
        )
    ) == roles


@pytest.mark.parametrize("restart", [False, True], ids=["owned_response", "restart"])
async def test_actual0058_normal_filled_data_and_hold_commit_together_and_replay(
    monkeypatch, _actual58_demo_lab, _template, restart
):
    """Production DB writer/trigger path, with only fictional Source ingress."""
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    operator_digest = sha(b"declared DB0058 protected-entry request")
    journal, _ = await prepare_public_reservation(
        selected,
        item,
        recorded,
        issued,
        source_plan,
        _template,
        protected_request_sha256=operator_digest,
        retain_uncertain=not restart,
    )
    original, _ = declared_public_original_oco(journal.target)
    original = _sessions(original, "normal58-original")
    await wait_until(original[-1][1].eof_at)
    assessment = facts.assess_native_reconciliation_v1(journal.target, original)
    assert assessment.filled_and_protected is True
    # The fixture supplies the already authenticated private Source boundary;
    # the real DB0058 selected transaction, target, append, SQL guards and
    # independent durable replay remain production code. This does not attest
    # that a venue, native Source owner or post-submit caller was exercised.
    binding = object()
    source = native.NativeReconciliationSourceContextV1(
        None,
        item.scope,
        selected.writer_factory,
        source_plan["origin"],
        recorded["control"].pins.credential_session_sha256,
        object(),
        None if restart else object(),
    )
    state = {
        "kind": "recovery" if restart else "current",
        "reservation_id": journal.target.reservation_id,
        "assessment": assessment,
        "durable_assessment": assessment,
        "durable_observations": original,
    }

    def fixture_source(actual):
        assert actual is binding
        return state, source

    def fixture_profile(actual):
        assert actual is binding
        return selected, roles

    async def fixture_scan(actual, raw):
        assert actual is binding and type(raw) is bytes and raw

    with monkeypatch.context() as fixture:
        fixture.setattr(postsubmit, "_source", fixture_source)
        fixture.setattr(postsubmit, "_database_profile", fixture_profile)
        fixture.setattr(postsubmit, "_scan", fixture_scan)
        try:
            async with postsubmit._transaction(binding) as parts:
                target = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                state["target"] = replace(target, facts=journal.target)
            purpose = target.intent.normal_protected_entry_purpose
            assert purpose.operator_request_sha256 == operator_digest
            assert purpose.reservation_id == journal.target.reservation_id
            if restart:
                assert (target.current_state, target.current_state_revision) == (
                    "consumed",
                    2,
                )
                assert await protected.read_owned_protected_history_v1(binding) is None
                assert (
                    await postsubmit.read_native_recovery_close_history_v1(binding)
                    is None
                )
                state["recovery_protected_entry_purpose"] = (
                    protected._read_recovery_protected_entry_purpose_v1(binding)
                )
                assert state["recovery_protected_entry_purpose"] == purpose
                await postsubmit.record_native_initial_v1(binding)
            else:
                state["protected_entry_caller"] = {
                    "frozen_native_plan": SimpleNamespace(
                        protected_request_sha256=operator_digest
                    )
                }
                state["response_source"] = SimpleNamespace(
                    transport_facts=SimpleNamespace(
                        request_json=target.request_json,
                        intent=target.intent,
                        consumed=target.consumed,
                    )
                )
                async with selected.writer_factory() as session, session.begin():
                    await journal.append(
                        session,
                        {"version": "ctcc.declared_public58_initial.v1"},
                        kind="initial",
                    )
            async with selected.writer_factory() as session, session.begin():
                manifest, _ = await journal.manifest(
                    session, original, assessment, label="normal58-original"
                )
            state["durable_readback_manifest_id"] = manifest
            result = await postsubmit.finish_native_reconciliation_v1(binding)
            assert result.risk_hold_retained is True
            assert result.execution_authority is result.order_retry_authority is False
            held_id = state["normal_hold_committed"][0]
            async with selected.writer_factory() as session, session.begin():
                rows = (
                    await session.execute(
                        text(
                            "SELECT sequence,outcome_id,previous_sha256,"
                            "capture_json::jsonb->>'version' AS version,xmin::text "
                            "FROM public.qualification_submission_outcomes "
                            "WHERE reservation_id=:rid ORDER BY sequence"
                        ),
                        {"rid": journal.target.reservation_id},
                    )
                ).all()
                status = (
                    await session.execute(
                        text(
                            "SELECT state,state_revision FROM public.qualification_reservations "
                            "WHERE reservation_id=:rid"
                        ),
                        {"rid": journal.target.reservation_id},
                    )
                ).one()
                spool_count = await session.scalar(
                    text(
                        "SELECT count(*) FROM public.qualification_report_spool "
                        "WHERE reservation_id=:rid"
                    ),
                    {"rid": journal.target.reservation_id},
                )
                reader_xid = await session.scalar(
                    text("SELECT pg_current_xact_id()::text")
                )
            generic, holding = rows[-2:]
            assert (generic.version, holding.version) == (
                "ctcc.native_verified_reconciliation_data.v1",
                hold_schema.HOLD_VERSION,
            )
            assert generic.sequence + 1 == holding.sequence
            assert generic.outcome_id == result.outcome_id
            assert holding.outcome_id == held_id
            assert holding.previous_sha256 == generic.outcome_id
            assert generic.xmin == holding.xmin
            assert generic.xmin != str(int(reader_xid) % (2**32))
            assert tuple(status) == ("uncertain", 3)
            assert ("owned_filled_result" in state) is not restart
            assert spool_count == 0
            assert not any(
                row.version
                in (
                    "ctcc.native_controlled_close_intent.v1",
                    hold_schema.TERMINAL_VERSION,
                )
                for row in rows
            )
            replay = await protected.read_owned_protected_history_v1(binding)
            assert replay.hold_outcome_id == held_id
            assert replay.original_assessment_sha256 == sha(assessment.receipt_json)
            assert replay.read_metadata[8] != reader_xid
            if restart:
                # The venue pages remain declared synthetic. The original
                # HOLD, raw-page append, independent replay and selected
                # DB0058 SQL transactions below are production code.
                _, open_pages = protected_open(journal.target, original=original)
                open_pages = _sessions(open_pages, "normal58-open")
                await wait_until(open_pages[-1][1].eof_at)
                state["observations"] = list(open_pages)
                raw_manifest_id = await postsubmit.retain_native_readback_v1(binding)
                assert state["durable_raw_manifest_id"] == raw_manifest_id
                opened = await protected.append_owned_protected_open_readback_v1(
                    binding
                )
                assert (
                    opened.classification == "original_position_protected_hold_retained"
                )
                assert opened.risk_hold_retained is True
                assert (
                    opened.execution_authority is opened.order_retry_authority is False
                )
                verified = state["verified_normal_protected_recovery"]
                assert verified[0] is opened
                assert verified[2] == open_pages
                assert verified[3][8] != replay.read_metadata[8]
                opened_data = decode(verified[1].receipt_json)
                original_algo = facts.chain(
                    original,
                    "algo_oco",
                    "/api/v5/trade/orders-algo-pending",
                    {"ordType": "oco"},
                    "algoId",
                )
                current_position = facts.one(
                    open_pages[2:], "positions", "/api/v5/account/positions", {}
                )
                assert len(original_algo) == len(current_position) == 1
                assert (
                    opened_data["version"]
                    == "ctcc.native_original_protected_open_data.v2"
                )
                assert (
                    opened_data["original_intent_sha256"]
                    == journal.target.intent_sha256
                )
                assert (
                    opened_data["original_protection_algo_id"]
                    == original_algo[0]["algoId"]
                )
                assert opened_data["position_id"] == current_position[0]["posId"]
                assert opened_data["risk_hold_retained"] is True
                assert opened_data["release_authority"] is False
                async with postsubmit._transaction(binding) as parts:
                    durable = await postsubmit._outcomes(parts[3], state["target"])
                    versions = [
                        decode(row.capture_json.encode(), 140000)["version"]
                        for row in durable
                    ]
                    assert versions.count("ctcc.native_protected_open_readback.v1") == 1
                    assert hold_schema.HOLD_VERSION in versions
                    assert hold_schema.TERMINAL_VERSION not in versions
                    assert "ctcc.native_controlled_close_intent.v1" not in versions
                    assert (
                        await parts[3].scalar(
                            text(
                                "SELECT count(*) FROM "
                                "public.qualification_report_spool "
                                "WHERE reservation_id=:rid"
                            ),
                            {"rid": journal.target.reservation_id},
                        )
                        == 0
                    )
                    current_target = await postsubmit._target_locked(
                        binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                    )
                    assert (
                        current_target.current_state,
                        current_target.current_state_revision,
                    ) == ("uncertain", 3)
                    count_before_tamper = len(durable)
                # A changed signed selector body must fail before any second
                # DATA append or release; retain the original raw manifest.
                state["durable_observations"] = mutate_protected_open(
                    open_pages, "protected_selector_algo", "slTriggerPx", "1"
                )
                with pytest.raises(ValueError):
                    await protected.append_owned_protected_open_readback_v1(binding)
                async with postsubmit._transaction(binding) as parts:
                    durable = await postsubmit._outcomes(parts[3], state["target"])
                    assert len(durable) == count_before_tamper
                    current_target = await postsubmit._target_locked(
                        binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                    )
                    assert (
                        current_target.current_state,
                        current_target.current_state_revision,
                    ) == ("uncertain", 3)
            assert await _guards(owner) == before
        finally:
            postsubmit._RECOVERY_HISTORY_BUFFERS_V1.pop(binding, None)


async def test_actual0058_retrospective_oco_data_keeps_reservation_held(
    monkeypatch, _actual58_demo_lab, _template
):
    """Actual restricted transaction and raw readback with declared venue pages."""
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    journal, _ = await prepare_public_reservation(
        selected,
        item,
        recorded,
        issued,
        source_plan,
        _template,
        protected_request_sha256=sha(b"declared retrospective normal entry"),
        retain_uncertain=False,
    )
    observations = declared_retrospective_records(journal.target)
    await wait_until(observations[-1][1].eof_at)
    binding = object()
    source = native.NativeReconciliationSourceContextV1(
        None,
        item.scope,
        selected.writer_factory,
        source_plan["origin"],
        sha(b"declared fresh retrospective credential session"),
        object(),
        None,
    )
    state = {
        "kind": "recovery",
        "reservation_id": journal.target.reservation_id,
        "observations": list(observations),
    }

    def fixture_source(actual):
        assert actual is binding
        return state, source

    def fixture_profile(actual):
        assert actual is binding
        return selected, roles

    async def fixture_scan(actual, raw):
        assert actual is binding and type(raw) is bytes and raw

    with monkeypatch.context() as fixture:
        fixture.setattr(postsubmit, "_source", fixture_source)
        fixture.setattr(postsubmit, "_database_profile", fixture_profile)
        fixture.setattr(postsubmit, "_scan", fixture_scan)
        try:
            async with postsubmit._transaction(binding) as parts:
                target = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                assert (target.current_state, target.current_state_revision) == (
                    "consumed",
                    2,
                )
                state["target"] = replace(target, facts=journal.target)
            assert await protected.read_owned_protected_history_v1(binding) is None
            assert (
                await postsubmit.read_native_recovery_close_history_v1(binding) is None
            )
            state["recovery_protected_entry_purpose"] = (
                protected._read_recovery_protected_entry_purpose_v1(binding)
            )
            await postsubmit.record_native_initial_v1(binding)
            await postsubmit.retain_native_readback_v1(binding)
            result = await postsubmit.record_native_retrospective_oco_data_v1(binding)
            assert (
                result.classification
                == "retrospective_original_oco_terminal_evidence_retained"
            )
            assert result.risk_hold_retained is True
            assert result.execution_authority is result.order_retry_authority is False
            replay = state["verified_retrospective_oco_recovery"]
            assert replay[0] is result and replay[2] == observations
            assessment = decode(replay[1].receipt_json)
            assert assessment["prior_active_protection_state"] is None
            assert assessment["release_authority"] is False
            async with postsubmit._transaction(binding) as parts:
                rows = await postsubmit._outcomes(parts[3], state["target"])
                assert parts[-1][8] != replay[3][8]
                documents = [decode(row.capture_json.encode(), 140000) for row in rows]
                versions = [doc["version"] for doc in documents]
                assert hold_schema.HOLD_VERSION not in versions
                assert hold_schema.TERMINAL_VERSION not in versions
                assert "ctcc.native_controlled_close_intent.v1" not in versions
                assert (
                    versions.count(
                        "ctcc.native_retrospective_oco_terminal_journal_data.v1"
                    )
                    == 1
                )
                assert rows[-1].outcome_id == result.outcome_id
                assert documents[-1]["risk_hold_retained"] is True
                current = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                assert (current.current_state, current.current_state_revision) == (
                    "uncertain",
                    3,
                )
            assert await _guards(owner) == before
        finally:
            postsubmit._RECOVERY_HISTORY_BUFFERS_V1.pop(binding, None)


@pytest.mark.parametrize(
    "mutation", ["changed_protection", "partial_fill", "ambiguous_child"]
)
async def test_actual0058_public_changed_or_incomplete_oco_remains_durably_held(
    monkeypatch, _actual58_demo_lab, _template, mutation
):
    owner, selected, _ = _actual58_demo_lab
    before = await _guards(owner)
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, _template
    )
    journal, _ = await prepare_public_reservation(
        selected, item, recorded, issued, source_plan, _template
    )
    original, current, hold = await journal.seed_hold(recorded)
    rejected = await journal.close(original, current, hold, mutation=mutation)
    assert await journal.readback_held() != rejected.write_xid
    await journal.journal_data_readback("uncertain")
    assert await _guards(owner) == before


@asynccontextmanager
async def _marked_retrospective(
    monkeypatch, owner, selected, template, *, profile=profiles.DB0059, mutate=False
):
    """Only synthetic venue ingress; all locks, triggers and SQL roles are real."""
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profile
    )
    assert roles.observation.database_head == profiles.head(profile)
    label = f"retrospective{profiles.head(profile)[-2:]}"
    _, item, recorded, issued, source_plan, _ = await prepare_public_source(
        monkeypatch, owner, selected, template
    )
    journal, _ = await prepare_public_reservation(
        selected,
        item,
        recorded,
        issued,
        source_plan,
        template,
        protected_request_sha256=sha(f"declared {label} protected entry".encode()),
        retain_uncertain=False,
    )
    observations = declared_retrospective_records(journal.target)
    if mutate:
        changed = []
        for role, page in observations:
            if role == "retrospective_algo_by_client":
                rows = facts.rows(page)
                assert len(rows) == 1
                rows[0]["ordIdList"] = ["10002", "10003"]
                page = replace(page, raw_body=canonical({"code": "0", "data": rows}))
            changed.append((role, page))
        observations = tuple(changed)
    await wait_until(observations[-1][1].eof_at)
    binding = object()
    source = native.NativeReconciliationSourceContextV1(
        None,
        item.scope,
        selected.writer_factory,
        source_plan["origin"],
        sha(f"declared fresh {label} credential session".encode()),
        object(),
        None,
    )
    state = {
        "kind": "recovery",
        "reservation_id": journal.target.reservation_id,
        "observations": list(observations),
    }

    def fixture_source(actual):
        assert actual is binding
        return state, source

    def fixture_profile(actual):
        assert actual is binding
        return selected, roles

    async def fixture_scan(actual, raw):
        assert actual is binding and type(raw) is bytes and raw

    with monkeypatch.context() as fixture:
        fixture.setattr(postsubmit, "_source", fixture_source)
        fixture.setattr(postsubmit, "_database_profile", fixture_profile)
        fixture.setattr(postsubmit, "_scan", fixture_scan)
        try:
            async with postsubmit._transaction(binding) as parts:
                target = await postsubmit._target_locked(
                    binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
                )
                assert (target.current_state, target.current_state_revision) == (
                    "consumed",
                    2,
                )
                state["target"] = replace(target, facts=journal.target)
            assert await protected.read_owned_protected_history_v1(binding) is None
            assert (
                await postsubmit.read_native_recovery_close_history_v1(binding) is None
            )
            state["recovery_protected_entry_purpose"] = (
                protected._read_recovery_protected_entry_purpose_v1(binding)
            )
            await postsubmit.record_native_initial_v1(binding)
            await postsubmit.retain_native_readback_v1(binding)
            yield binding, state, journal, roles
        finally:
            postsubmit._RECOVERY_HISTORY_BUFFERS_V1.pop(binding, None)


async def test_actual0059_retrospective_oco_sql_release_and_replay(
    monkeypatch, _actual59_demo_lab, _template
):
    """A valid declared exit is DATA until the genuine DB0059 terminal commit."""
    from app.database.repositories import native_retrospective_oco_v59 as release
    from app.domain import native_retrospective_oco_schema_v59 as schema59

    owner, selected, _ = _actual59_demo_lab
    guards_before = await _guards(owner)
    async with _marked_retrospective(monkeypatch, owner, selected, _template) as (
        binding,
        state,
        journal,
        roles,
    ):
        result = await postsubmit.record_native_retrospective_oco_data_v1(binding)
        assert result.risk_hold_retained is True
        assert result.execution_authority is result.order_retry_authority is False
        original_assessment = state["verified_retrospective_oco_recovery"][1]
        assert release.retrospective_schema_selected_v59(binding) is True
        async with selected.writer_factory() as session, session.begin():
            assert (
                await session.scalar(
                    text(
                        "SELECT public."
                        "qualification_native_retrospective_oco_flat_data_v59(:rid,:at)"
                    ),
                    {"rid": journal.target.reservation_id, "at": datetime.now(UTC)},
                )
                is False
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT state FROM public.qualification_reservations "
                        "WHERE reservation_id=:rid"
                    ),
                    {"rid": journal.target.reservation_id},
                )
                == "uncertain"
            )
        settled = await release.finish_native_retrospective_oco_v59(binding, result)
        assert settled.classification == release.CLASSIFICATION
        assert settled.risk_hold_retained is False
        assert settled.execution_authority is settled.order_retry_authority is False
        closed = state["verified_retrospective_oco_flat_closure"]
        assert closed.outcome_id == settled.outcome_id
        assert closed.terminal_data_outcome_id == result.outcome_id
        assert closed.assessment.receipt_json == original_assessment.receipt_json
        async with selected.writer_factory() as session, session.begin():
            rows = (
                await session.execute(
                    text(
                        "SELECT sequence,outcome_id,previous_sha256,"
                        "capture_json::jsonb->>'version' AS version,xmin::text "
                        "FROM public.qualification_submission_outcomes "
                        "WHERE reservation_id=:rid ORDER BY sequence"
                    ),
                    {"rid": journal.target.reservation_id},
                )
            ).all()
            status = (
                await session.execute(
                    text(
                        "SELECT state,state_revision FROM "
                        "public.qualification_reservations "
                        "WHERE reservation_id=:rid"
                    ),
                    {"rid": journal.target.reservation_id},
                )
            ).one()
            transition = (
                await session.execute(
                    text(
                        "SELECT reason_code,evidence_json::jsonb AS evidence,"
                        "xmin::text FROM public.qualification_reservation_transitions "
                        "WHERE reservation_id=:rid AND state_revision=4"
                    ),
                    {"rid": journal.target.reservation_id},
                )
            ).one()
            reader_xid = await session.scalar(text("SELECT pg_current_xact_id()::text"))
        data, closure = rows[-2:]
        assert (data.version, closure.version) == (
            "ctcc.native_retrospective_oco_terminal_journal_data.v1",
            schema59.TERMINAL_VERSION,
        )
        assert data.sequence + 1 == closure.sequence
        assert closure.previous_sha256 == data.outcome_id == result.outcome_id
        assert closure.outcome_id == settled.outcome_id
        assert closure.xmin == transition.xmin
        assert closure.xmin != str(int(reader_xid) % (2**32))
        assert tuple(status) == ("reconciled_flat", 4)
        assert transition.reason_code == schema59.TRANSITION_REASON
        assert transition.evidence["outcome_id"] == closure.outcome_id
        assert transition.evidence["terminal_data_outcome_id"] == data.outcome_id
        assert not any(
            row.version
            in (
                hold_schema.HOLD_VERSION,
                hold_schema.TERMINAL_VERSION,
                "ctcc.native_controlled_close_intent.v1",
            )
            for row in rows
        )
        assert closed.read_metadata[8] != reader_xid
        async with postsubmit._transaction(binding) as parts:
            refreshed = await postsubmit._target_locked(
                binding, parts[1], parts[2], parts[3], parts[4], parts[-1]
            )
            assert (refreshed.current_state, refreshed.current_state_revision) == (
                "reconciled_flat",
                4,
            )
            state["target"] = replace(refreshed, facts=journal.target)
        replay = await release.read_native_retrospective_oco_flat_v59(binding)
        assert replay is not None
        assert replay.outcome_id == closed.outcome_id
        assert replay.terminal_data_outcome_id == closed.terminal_data_outcome_id
        assert replay.witness_json == closed.witness_json
        assert replay.assessment.receipt_json == closed.assessment.receipt_json
        assert replay.observations == closed.observations
        assert replay.read_metadata[8] != closed.read_metadata[8]
        first_report = forensics.reconstruct_native_retrospective_oco_forensics_v59(
            journal.target, closed.observations
        )
        replay_report = forensics.reconstruct_native_retrospective_oco_forensics_v59(
            journal.target, replay.observations
        )
        report = decode(replay_report.receipt_json, 140000)
        assert replay_report.receipt_json == first_report.receipt_json
        assert report["terminal_assessment_sha256"] == settled.receipt_sha256
        assert report["intent_sha256"] == journal.target.intent_sha256
        assert report["reservation_id"] == settled.reservation_id
        assert replay_report.analysis.position_status == "flat"
        assert replay_report.analysis.pnl.value is None
        assert (
            replay_report.report_eligible is replay_report.execution_authority is False
        )
        async with selected.writer_factory() as session, session.begin():
            after = (
                (
                    await session.execute(
                        text(
                            "SELECT outcome_id FROM public.qualification_submission_outcomes "
                            "WHERE reservation_id=:rid ORDER BY sequence"
                        ),
                        {"rid": journal.target.reservation_id},
                    )
                )
                .scalars()
                .all()
            )
        assert tuple(after) == tuple(row.outcome_id for row in rows)
        assert await _guards(owner) == guards_before
        assert (
            await observe_restricted_native_roles_0056_witness_v1(
                selected, source=ROOT, profile=profiles.DB0059
            )
        ) == roles


async def test_actual0059_changed_retrospective_child_never_releases_risk(
    monkeypatch, _actual59_demo_lab, _template
):
    """Changed synthetic raw child evidence cannot produce terminal SQL DATA."""
    from app.trade_qualification.native_reconciliation_facts_v1 import (
        NativeReconciliationFactsError,
    )

    owner, selected, _ = _actual59_demo_lab
    guards_before = await _guards(owner)
    async with _marked_retrospective(
        monkeypatch, owner, selected, _template, mutate=True
    ) as (binding, state, journal, _roles):
        with pytest.raises(NativeReconciliationFactsError):
            await postsubmit.record_native_retrospective_oco_data_v1(binding)
        assert "verified_retrospective_oco_recovery" not in state
        async with selected.writer_factory() as session, session.begin():
            assert (
                await session.scalar(
                    text(
                        "SELECT public."
                        "qualification_native_retrospective_oco_flat_data_v59(:rid,:at)"
                    ),
                    {"rid": journal.target.reservation_id, "at": datetime.now(UTC)},
                )
                is False
            )
            status = (
                await session.execute(
                    text(
                        "SELECT state,state_revision FROM "
                        "public.qualification_reservations "
                        "WHERE reservation_id=:rid"
                    ),
                    {"rid": journal.target.reservation_id},
                )
            ).one()
            assert tuple(status) == ("uncertain", 3)
            assert (
                await session.scalar(
                    text(
                        "SELECT count(*) FROM "
                        "public.qualification_reservation_transitions "
                        "WHERE reservation_id=:rid AND state_revision=4"
                    ),
                    {"rid": journal.target.reservation_id},
                )
                == 0
            )
            assert (
                await session.scalar(
                    text(
                        "SELECT count(*) FROM public.qualification_submission_outcomes "
                        "WHERE reservation_id=:rid AND capture_json::jsonb->>'version'="
                        "'ctcc.native_retrospective_oco_flat_closure.v1'"
                    ),
                    {"rid": journal.target.reservation_id},
                )
                == 0
            )
        assert await _guards(owner) == guards_before


async def _stop_retained_owner59_fixture(owner, selected, scope):
    """Use a real stop, and close the already-declared synthetic owner's lease."""
    repository = DemoControlRepository(
        selected.writer_factory, clock=lambda: datetime.now(UTC)
    )
    stop = await repository.latch_stop(
        scope, command_id=sha(b"declared owner59 retained fixture stop")
    )
    assert stop.state.emergency_stop is True and stop.state.arm_request_id is None
    async with selected.writer_factory.begin() as session:
        row = await repository._locked(session, scope)
        stopped, head = await repository._snapshot(session, row)
        assert (stopped, head) == (stop.state, stop.event_sha256)
        now = datetime.now(UTC)
        if stopped.lease_until > now:
            # The fixture declares a synthetic owner hash rather than supplying
            # his token. Write the genuine release event with the held SQL owner.
            command_id = sha(b"declared owner59 retained fixture release")
            released = control.advance(
                stopped,
                owner_sha256=stopped.owner_sha256,
                owner_epoch=stopped.owner_epoch,
                expected_revision=stopped.revision,
                action="release",
                command_id=command_id,
                now=now,
            )
            await repository._store(
                session,
                row,
                released,
                command_id=command_id,
                action="release",
                previous_sha256=head,
            )
    verified = await repository.read(scope)
    assert verified.state.emergency_stop is True
    assert verified.state.arm_request_id is None
    assert verified.state.lease_until <= verified.observed_at
    factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    async with factory.begin() as session:
        session.add(
            DemoAutomationState(
                **genesis._stopped_values(
                    verified.state.updated_at, verified.event_sha256
                )
            )
        )


async def test_actual0058_owner59_migration_preserves_retained_demo_uncertainty(
    monkeypatch, _actual58_demo_lab, _template
):
    """Run real owner rehearsal/commit/readback over held DATA in a TLS lab.

    Venue observations and the original owner are declared synthetic. This
    calls the actual locked SQL core, not the owner CLI archive/credential path.
    """
    owner, selected, names = _actual58_demo_lab
    async with _marked_retrospective(
        monkeypatch, owner, selected, _template, profile=profiles.DB0058
    ) as (binding, _, journal, _):
        held = await postsubmit.record_native_retrospective_oco_data_v1(binding)
        assert held.risk_hold_retained is True and held.execution_authority is False
        scope = control.ControlScope("demo", journal.target.request.scope.account_id)
    await _stop_retained_owner59_fixture(owner, selected, scope)

    async with owner.connect() as connection, connection.begin():
        for sql in owner59.owner_tools.old._READBACK_SETTINGS:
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
    pins = owner59.OwnerProfileUpgrade0059PinsV1(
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
    before_identity, incarnation = await owner59._role_observation(
        selected, owner, pins
    )
    before = await owner59._readonly_inventory(owner, pins)
    assert before["retained_marked_demo_uncertain_count"] == 1
    try:
        final = await owner59._commit_once(owner, pins, owner59._script(), before)
    except owner59.OwnerProfileUpgrade0059Refused as error:
        pytest.fail("owner59_retained_fixture_refusal:" + error.stage)
    after_pins = replace(
        pins,
        route=replace(pins.route, database_head="0059"),
        installed_catalog_sha256=owner59._installed_pin(final),
    )
    after_identity, after_incarnation = await owner59._role_observation(
        selected, owner, after_pins
    )
    assert after_incarnation == incarnation
    assert before_identity.role_oids == after_identity.role_oids == role_oids
    assert (
        after_identity.execution_authority is after_identity.startup_admission is False
    )
    observed = await owner59._readonly_inventory(owner, after_pins)
    assert observed == final and observed["retained_marked_demo_uncertain_count"] == 1
    owner59._preserved(before, observed)

    async with owner.connect() as connection, connection.begin():
        assert (
            await connection.scalar(
                text("SELECT version_num FROM public.alembic_version")
            )
            == "0059"
        )
        acl = tuple(
            (
                await connection.execute(
                    text("""SELECT a.grantee::bigint,a.grantor::bigint,a.privilege_type,a.is_grantable
FROM pg_catalog.pg_proc f CROSS JOIN LATERAL pg_catalog.aclexplode(f.proacl) a
WHERE f.oid=pg_catalog.to_regprocedure(:target) AND a.grantee<>f.proowner"""),
                    {"target": f"public.{owner59._PREDICATE_TARGET}"},
                )
            ).all()
        )
        assert acl == ((role_oids[0], actual[4], "EXECUTE", False),)
        retained = (
            await connection.execute(
                text("""SELECT r.state,r.state_revision,o.outcome_id,o.capture_json::jsonb->>'version'
FROM public.qualification_reservations r
JOIN public.qualification_submission_outcomes o ON o.reservation_id=r.reservation_id
WHERE r.reservation_id=:rid ORDER BY o.sequence DESC LIMIT 1"""),
                {"rid": held.reservation_id},
            )
        ).one()
        assert tuple(retained) == (
            "uncertain",
            3,
            held.outcome_id,
            "ctcc.native_retrospective_oco_terminal_journal_data.v1",
        )
