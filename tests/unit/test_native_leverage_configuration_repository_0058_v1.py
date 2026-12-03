"""Synthetic SQL observations only. The held intent/replay runs no network I/O."""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import make_transient_to_detached

from app.database.models.qualification_ledger import QualificationAccountScope
from app.database.repositories import native_leverage_configuration_v55 as repository
from app.database.repositories import qualification_native_checkpoint_v2 as checkpoint
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
)
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical, decode, sha
from app.trade_qualification import (
    native_controlled_account_source_v6 as source_bootstrap,
)
from app.trade_qualification import native_leverage_configuration_v1 as actor
from app.trade_qualification.demo_control import ControlPins, ControlScope, ControlState
from tests.unit.test_owned_checkpoint_profiles0057_v1 import roles


@pytest.fixture
async def configuration_transaction(monkeypatch):
    assert source_bootstrap._source_bootstrap_marker_v6() is None

    async def refuse_connection():
        pytest.fail("synthetic configuration transaction opened a database connection")

    engine = create_async_engine(
        "postgresql+asyncpg://", async_creator=refuse_connection
    )
    factory = async_sessionmaker(engine)
    selected = ConfiguredNativeDemoFactoriesV2(factory, *(object() for _ in range(4)))
    original_roles = roles(profiles.DB0058)
    now = datetime(2026, 12, 3, 8, tzinfo=UTC)
    scope = checkpoint.ledger.LedgerScope(
        environment="demo", account_id="730061", settlement_currency="USDT"
    )
    control_scope = ControlScope(scope.environment, scope.account_id)
    control = ControlState(
        scope=control_scope,
        revision=3,
        owner_sha256="1" * 64,
        owner_epoch=1,
        lease_until=now + timedelta(seconds=60),
        pins=ControlPins("2" * 64, "3" * 64, "4" * 64),
        emergency_stop=False,
        arm_request_id=None,
        arm_expires_at=None,
        created_at=now,
        updated_at=now,
    )
    event = "a" * 64
    actor_catalog = SimpleNamespace(database_head="0058", definitions="b" * 64)
    observation = SimpleNamespace(
        control=SimpleNamespace(state=control, event_sha256=event),
        writer_catalog=actor_catalog,
    )
    request = canonical(
        {"instId": "BTC-USDT-SWAP", "lever": "5", "mgnMode": "isolated"}
    )
    plan = canonical({"selected_leverage": 5})
    source_receipt = canonical({"source": "synthetic_unit_fixture"})
    source_view = SimpleNamespace(
        session_factory=factory,
        scope=scope,
        control_state=control,
        control_event_sha256=event,
        source_receipt_json=source_receipt,
        original_expires_at=now + timedelta(seconds=60),
        plan=SimpleNamespace(
            request_json=request,
            receipt_json=plan,
            receipt_sha256=sha(plan),
        ),
    )
    scope_data = {
        "environment": scope.environment,
        "account_id": scope.account_id,
        "settlement_currency": scope.settlement_currency,
        "account_revision": 0,
        "ledger_revision": 2,
        "claims_json": None,
        "claims_sha256": None,
        "created_at": now,
        "updated_at": now,
    }
    ctx = SimpleNamespace(
        owned_database=(selected, original_roles),
        source_view=source_view,
        expected_control_state=control,
        expected_control_event_sha256=event,
        sampled_at=now,
        scope_json=repository._row(scope_data, repository._SCOPE_NAMES),
    )
    document = canonical(
        {"account_revision": 0, "previous_ledger_revision": 2, "ledger_revision": 3}
    )
    binding = object()
    records = {}
    fixture = SimpleNamespace(
        ctx=ctx,
        binding=binding,
        document=document,
        selected=selected,
        original_roles=original_roles,
        changes=set(),
        sessions=[],
        held_sessions=[],
        portfolios=[],
        written=None,
        expected_scope=scope_data,
    )
    legacy_catalog = AsyncMock(
        side_effect=repository.NativeConfigurationRepositoryError(
            "synthetic_db0058_must_not_fall_back_to_legacy"
        )
    )
    legacy_control = AsyncMock(return_value=(control, event))
    fixture.legacy_catalog = legacy_catalog
    fixture.legacy_control = legacy_control

    def replay(actual, *, key):
        assert actual is binding and key is repository._SOURCE_KEY_V1
        return ctx

    def transaction(session):
        current = session.sync_session.get_transaction()
        assert current is not None and current.is_active
        if current not in records:
            number = len(records) + 1
            records[current] = number
            fixture.sessions.append(session)
        return records[current]

    @asynccontextmanager
    async def lower(factories, session, selected_scope, *, roles, purpose, profile):
        assert factories is selected and selected_scope == control_scope
        if roles is not original_roles:
            raise checkpoint.locked.NativeLockedDemoControl0056Error(
                "synthetic_wrong_original_writer"
            )
        assert profile is profiles.DB0058
        assert (
            purpose
            is checkpoint.locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION
        )
        number = transaction(session)
        fixture.held_sessions.append((session, number, roles))

        def check():
            assert transaction(session) == number

        current = observation
        if "control_drift" in fixture.changes:
            current = SimpleNamespace(
                control=SimpleNamespace(
                    state=replace(control, revision=4), event_sha256=event
                ),
                writer_catalog=actor_catalog,
            )
        yield SimpleNamespace(observation=current, check_held=check)
        check()

    async def observe(session, *, profile):
        assert profile is profiles.DB0058
        if "catalog_drift" in fixture.changes:
            return SimpleNamespace(database_head="0058", definitions="c" * 64)
        return actor_catalog

    function_rows = {}
    for label, _, source in repository.schema.source_descriptor():
        name = source.split("(", 1)[0].rsplit(".", 1)[1]
        function_rows[name] = (
            source.split("$f$")[1],
            False,
            False,
            "plpgsql" if label in ("guard", "fence") else "sql",
            ["search_path=pg_catalog, public, pg_temp"],
        )

    async def execute(session, statement, parameters=None):
        number = transaction(session)
        sql = str(statement)
        if sql.startswith(("SET ", "LOCK TABLE ")):
            return None
        if statement is repository._META_SQL:
            return SimpleNamespace(
                one=lambda: (
                    "synthetic_writer",
                    "synthetic_writer",
                    "none",
                    501,
                    False,
                    False,
                    False,
                    1700 + number,
                    str(800 + number),
                    now + timedelta(seconds=number),
                )
            )
        if "SELECT p.prosrc,p.prosecdef,p.proleakproof" in sql:
            return SimpleNamespace(all=lambda: [function_rows[parameters["name"]]])
        if sql.startswith("INSERT INTO public." + repository.schema.INTENT_TABLE):
            assert fixture.written is None and number == 1
            fixture.written = {
                **parameters,
                "db_role_oid": 501,
                "db_backend_pid": 1701,
                "db_transaction_id": "801",
                "db_recorded_at": now + timedelta(seconds=1),
            }
            fixture.expected_scope = {**scope_data, "ledger_revision": 3}
            return None
        if sql.startswith("SELECT * FROM public." + repository.schema.INTENT_TABLE):
            assert parameters == {"identity": sha(document)}
            intent = fixture.written
            if "changed_intent" in fixture.changes:
                intent = {
                    **intent,
                    "request_json": canonical({"tampered": True}).decode(),
                }
            return SimpleNamespace(
                mappings=lambda: SimpleNamespace(all=lambda: [intent])
            )
        if sql.startswith(
            (
                "SELECT * FROM public." + repository.schema.ATTEMPT_TABLE,
                "SELECT * FROM public." + repository.schema.RESULT_TABLE,
            )
        ):
            return SimpleNamespace(mappings=lambda: SimpleNamespace(all=list))
        if sql.startswith("SELECT * FROM public.qualification_account_scopes"):
            return SimpleNamespace(
                mappings=lambda: SimpleNamespace(one=lambda: fixture.expected_scope)
            )
        pytest.fail("unexpected SQL in declared configuration fixture")

    async def locked(ledger, session, selected_scope, *, create=False):
        assert ledger.session_factory is factory and selected_scope == scope
        assert create is False
        row = QualificationAccountScope(**fixture.expected_scope)
        make_transient_to_detached(row)
        session.add(row)
        return row

    async def portfolio(ledger, session, selected_scope, row, **kwargs):
        assert ledger.session_factory is factory and selected_scope == scope
        fixture.portfolios.append((session, row, kwargs))
        return SimpleNamespace(known_flat=True)

    monkeypatch.setattr(
        actor, "_replay_native_leverage_configuration_repository_v1", replay
    )
    monkeypatch.setattr(checkpoint.locked, "held_native_writer_control_0056_v1", lower)
    monkeypatch.setattr(
        checkpoint.locked.writer56,
        "observe_restricted_readwrite_writer_0056_v1",
        observe,
    )
    monkeypatch.setattr(
        repository.catalog, "verify_actual_issuer_catalog_v2", legacy_catalog
    )
    monkeypatch.setattr(
        repository.controls.DemoControlRepositoryV2,
        "read_in_transaction",
        legacy_control,
    )
    monkeypatch.setattr(AsyncSession, "execute", execute)
    monkeypatch.setattr(checkpoint.QualificationLedgerRepository, "_locked", locked)
    monkeypatch.setattr(
        checkpoint.QualificationLedgerRepository,
        "_read_portfolio_checkpoint_locked",
        portfolio,
    )
    monkeypatch.setattr(repository, "_EVENTS", {})
    monkeypatch.setattr(repository, "_READBACKS", {})
    try:
        yield fixture
    finally:
        await engine.dispose()


@pytest.mark.parametrize("profile", ["0058", "0055"])
async def test_configuration_intent_readback_keeps_exact_original_writer(
    configuration_transaction, profile
):
    fixture = configuration_transaction
    if profile == "0055":
        fixture.ctx.owned_database = None
        fixture.legacy_catalog.side_effect = None
        fixture.legacy_catalog.return_value = {
            "database_head": "0055",
            "native_baseline_admission": True,
        }
    cap = await repository.insert_configuration_intent_v1(
        fixture.binding, fixture.document, key=actor._REPOSITORY_KEY_V1
    )
    write = fixture.sessions[0]
    assert not write.in_transaction()
    replay = await repository.read_configuration_commit_v1(
        cap, key=actor._REPOSITORY_KEY_V1
    )
    read = fixture.sessions[1]
    assert write is not read and not read.in_transaction()
    assert replay.write_metadata[3] == replay.read_metadata[3] == 501
    assert (replay.write_metadata[7], replay.read_metadata[7]) == (1701, 1702)
    assert (replay.write_metadata[8], replay.read_metadata[8]) == ("801", "802")
    intent = decode(replay.intent_row_json)
    assert intent["intent_id"] == sha(fixture.document)
    assert intent["core_json"].encode() == fixture.document
    assert intent["source_sha256"] == sha(fixture.ctx.source_view.source_receipt_json)
    assert intent["control_event_sha256"] == fixture.ctx.expected_control_event_sha256
    assert intent["control_revision"] == fixture.ctx.expected_control_state.revision
    assert intent["plan_sha256"] == fixture.ctx.source_view.plan.receipt_sha256
    assert intent["request_sha256"] == sha(fixture.ctx.source_view.plan.request_json)
    assert intent["phase"] == "prepared"
    assert replay.attempt_row_json is replay.result_row_json is None
    assert replay.scope_json == repository._row(
        fixture.expected_scope, repository._SCOPE_NAMES
    )
    assert repository._replay_configuration_readback_v1(
        replay, key=actor._REPOSITORY_KEY_V1
    ) == (fixture.binding, replay)
    [(portfolio_session, _row, kwargs)] = fixture.portfolios
    assert portfolio_session is write
    if profile == "0058":
        assert fixture.held_sessions == [
            (write, 1, fixture.original_roles),
            (read, 2, fixture.original_roles),
        ]
        assert kwargs["_held0056"].session is write
        assert kwargs["_held0056"].profile is profiles.DB0058
        fixture.legacy_catalog.assert_not_awaited()
        fixture.legacy_control.assert_not_awaited()
    else:
        assert kwargs == {} and not fixture.held_sessions
        assert (
            fixture.legacy_catalog.await_count
            == fixture.legacy_control.await_count
            == 2
        )


@pytest.mark.parametrize(
    "problem",
    [
        "forged_roles",
        "dropped_roles",
        "catalog_drift",
        "control_drift",
        "changed_intent",
    ],
)
async def test_configuration_intent_readback_refuses_changed_0058_observation(
    configuration_transaction, problem
):
    fixture = configuration_transaction
    cap = await repository.insert_configuration_intent_v1(
        fixture.binding, fixture.document, key=actor._REPOSITORY_KEY_V1
    )
    fixture.changes.add(problem)
    if problem == "forged_roles":
        fixture.ctx.owned_database = (fixture.selected, replace(fixture.original_roles))
    elif problem == "dropped_roles":
        fixture.ctx.owned_database = None
    with pytest.raises(ValueError):
        await repository.read_configuration_commit_v1(cap, key=actor._REPOSITORY_KEY_V1)
    assert not repository._READBACKS
    if problem in ("forged_roles", "dropped_roles"):
        assert len(fixture.sessions) == 1
    fixture.legacy_catalog.assert_not_awaited()
    fixture.legacy_control.assert_not_awaited()
    assert fixture.written is not None
    assert fixture.written["core_json"].encode() == fixture.document
