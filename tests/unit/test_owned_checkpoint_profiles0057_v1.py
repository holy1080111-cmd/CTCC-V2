"""Closed profile DATA dispatch; synthetic captures never grant a source cap."""

from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.core.native_role_witness_0056_v1 import RestrictedNativeRoles0056WitnessV1
from app.database.repositories import (
    native_leverage_configuration_checkpoint_v55 as configuration,
)
from app.database.repositories import (
    native_leverage_configuration_v55 as config_repository,
)
from app.database.repositories import qualification_native_checkpoint_v2 as checkpoint
from app.demo_automation.native_server_selectors_v2 import (
    ConfiguredNativeDemoFactoriesV2,
)
from app.domain import native_database_profile_v1 as profiles
from app.trade_qualification import controlled_current_mirror_current55_v1 as mirror
from app.trade_qualification import controlled_writer_coverage_current55_v2 as coverage
from app.trade_qualification.demo_control import ControlScope, stopped_genesis


def roles(profile):
    observed = checkpoint.locked.roles56.RestrictedNativeRoles0056ObservationV1(
        "1" * 64,
        "2" * 64,
        "3" * 64,
        "4" * 64,
        schema=profiles.schema(
            profile, "ctcc.native_only.restricted0056_role_observation.v1"
        ),
        database_head=profiles.head(profile),
    )
    return RestrictedNativeRoles0056WitnessV1(
        observed,
        "5" * 64,
        "6" * 64,
        schema=profiles.schema(
            profile, "ctcc.native_only.restricted0056_runtime_witness.v1"
        ),
    )


@pytest.mark.parametrize("profile", [profiles.DB0056, profiles.DB0057])
def test_original_typed_role_profile_routes_without_promoting_deny(profile):
    original = roles(profile)
    assert checkpoint._profile_for_original_roles_v1(original) is profile
    assert original.execution_authority is original.startup_admission is False
    assert original.observation.admission == "DENY"


@pytest.mark.parametrize(
    "change",
    ["head", "schema", "witness_schema", "observation", "foreign", "admission"],
)
def test_partial_unknown_or_mixed_role_profile_cannot_select_a_contract(change):
    original = roles(profiles.DB0057)
    if change == "head":
        original = replace(
            original, observation=replace(original.observation, database_head="0058")
        )
    elif change == "schema":
        original = replace(
            original,
            observation=replace(
                original.observation, schema=roles(profiles.DB0056).observation.schema
            ),
        )
    elif change == "witness_schema":
        original = replace(original, schema=roles(profiles.DB0056).schema)
    elif change == "observation":
        original = replace(original, observation=SimpleNamespace(database_head="0057"))
    elif change == "foreign":
        original = {"database_head": "0057"}
    else:
        object.__setattr__(original.observation, "admission", "PASS")
    with pytest.raises(checkpoint.ledger.QualificationLedgerError):
        checkpoint._profile_for_original_roles_v1(original)


@pytest.mark.parametrize("profile", [profiles.DB0056, profiles.DB0057])
async def test_held_checkpoint_preserves_default56_call_shape_and_explicit57_rechecks(
    monkeypatch, profile
):
    engine = object()
    selected = ConfiguredNativeDemoFactoriesV2(
        SimpleNamespace(kw={"bind": SimpleNamespace(sync_engine=engine)}),
        *(object() for _ in range(4)),
    )
    session = SimpleNamespace(get_bind=Mock(return_value=engine), execute=AsyncMock())
    catalog = SimpleNamespace(database_head=profiles.head(profile))
    control = stopped_genesis(ControlScope("demo", "730061"), datetime.now(UTC))
    observation = SimpleNamespace(
        database_head=profiles.head(profile),
        control=SimpleNamespace(state=control, event_sha256="a" * 64),
        writer_catalog=catalog,
    )
    original_roles = roles(profile)
    seen = []

    @asynccontextmanager
    async def lower(actual, actual_session, scope, **kwargs):
        assert (actual, actual_session, scope) == (selected, session, control.scope)
        assert kwargs.pop("roles") is original_roles
        assert (
            kwargs.pop("purpose")
            is checkpoint.locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION
        )
        assert kwargs == profiles.arguments(profile)
        yield SimpleNamespace(
            observation=observation, check_held=lambda: seen.append("held")
        )

    repeat = AsyncMock(return_value=catalog)
    monkeypatch.setattr(checkpoint.locked, "held_native_writer_control_0056_v1", lower)
    monkeypatch.setattr(
        checkpoint.locked.writer56,
        "observe_restricted_readwrite_writer_0056_v1",
        repeat,
    )
    async with checkpoint.held_qualification_checkpoint_0056_v1(
        selected, session, control.scope, roles=original_roles
    ) as held:
        assert held.profile is profile and held.control is observation
        assert checkpoint._ACTIVE_HELD_CHECKPOINTS_0056[id(held)] is held
    assert id(held) not in checkpoint._ACTIVE_HELD_CHECKPOINTS_0056
    assert repeat.await_count == 2
    for call in repeat.await_args_list:
        assert call.args == (session,) and call.kwargs == profiles.arguments(profile)


def _source(profile):
    selected = ConfiguredNativeDemoFactoriesV2(*(object() for _ in range(5)))
    return SimpleNamespace(
        db0056_factories=selected,
        db0056_roles=roles(profile),
        session_factory=selected.writer_factory,
    )


def test_coverage57_receipt_labels_actual_successor_while56_contract_stays_exact():
    assert coverage._coverage_receipt_context_v2(_source(profiles.DB0056)) == {
        "schema_version": "ctcc.controlled_source_coverage.current55.v2"
    }
    assert coverage._coverage_receipt_context_v2(_source(profiles.DB0057)) == {
        "schema_version": "ctcc.controlled_source_coverage.current57.v2",
        "database_head": "0057",
    }
    legacy = SimpleNamespace(db0056_factories=None, db0056_roles=None)
    assert coverage._coverage_receipt_context_v2(legacy) == {
        "schema_version": "ctcc.controlled_source_coverage.current55.v2"
    }


def test_coverage_and_mirror_reject_mixed_schema_without_falling_back_to55():
    source = _source(profiles.DB0057)
    assert coverage._database_profile(source) == mirror._mirror_database_profile(source)
    source.db0056_roles = replace(
        source.db0056_roles, schema=roles(profiles.DB0056).schema
    )
    with pytest.raises(coverage.ControlledCoverageSourceErrorV2):
        coverage._database_profile(source)
    with pytest.raises(mirror.ControlledCurrentMirrorErrorV1):
        mirror._mirror_database_profile(source)


@pytest.mark.parametrize(
    ("profile", "sql_result"),
    [(profiles.DB0058, True), (profiles.DB0058, False), (profiles.DB0057, True)],
)
async def test_initial_leverage_fence_requires_held_db0058_and_exact_sql(
    monkeypatch, profile, sql_result
):
    async def refuse_connection():
        pytest.fail("unit case unexpectedly attempted a database connection")

    engine = create_async_engine(
        "postgresql+asyncpg://", async_creator=refuse_connection
    )
    factory = async_sessionmaker(engine)
    repository = checkpoint.QualificationLedgerRepository(
        factory, clock=lambda: datetime.now(UTC)
    )
    selected = ConfiguredNativeDemoFactoriesV2(factory, *(object() for _ in range(4)))
    scope = checkpoint.ledger.LedgerScope(
        environment="demo", account_id="730061", settlement_currency="USDT"
    )
    control_scope = ControlScope(scope.environment, scope.account_id)
    control = stopped_genesis(control_scope, datetime.now(UTC))
    catalog = SimpleNamespace(database_head=profiles.head(profile))
    observation = SimpleNamespace(
        database_head=profiles.head(profile),
        control=SimpleNamespace(state=control, event_sha256="a" * 64),
        writer_catalog=catalog,
    )
    original_roles = roles(profile)
    trace = []

    async with factory() as session:
        row = checkpoint.QualificationAccountScope(
            environment=scope.environment,
            account_id=scope.account_id,
            settlement_currency=scope.settlement_currency,
            account_revision=0,
            ledger_revision=2,
            claims_json=None,
            claims_sha256=None,
        )
        session.add(row)

        @asynccontextmanager
        async def lower(actual, actual_session, actual_scope, **kwargs):
            assert actual is selected and actual_session is session
            assert actual_scope == control_scope
            assert kwargs == {
                "roles": original_roles,
                "purpose": checkpoint.locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION,
                **profiles.arguments(profile),
            }
            yield SimpleNamespace(
                observation=observation, check_held=lambda: trace.append("held")
            )

        async def observe(actual_session, *, profile):
            assert actual_session is session
            assert profile.value == catalog.database_head
            trace.append("catalog")
            return catalog

        async def scalar(statement, arguments):
            assert str(statement) == (
                "SELECT public.qualification_leverage_configuration_initial_ledger_v55"
                "(:e,:a,:c,:ar,:lr,:cs)"
            )
            assert arguments == {
                "e": "demo",
                "a": "730061",
                "c": "USDT",
                "ar": 0,
                "lr": 2,
                "cs": None,
            }
            trace.append("sql")
            return sql_result

        monkeypatch.setattr(session, "execute", AsyncMock())
        monkeypatch.setattr(session, "scalar", scalar)
        monkeypatch.setattr(
            checkpoint.locked, "held_native_writer_control_0056_v1", lower
        )
        monkeypatch.setattr(
            checkpoint.locked.writer56,
            "observe_restricted_readwrite_writer_0056_v1",
            observe,
        )
        legacy = AsyncMock()
        monkeypatch.setattr(
            configuration.catalog, "verify_actual_issuer_catalog_v2", legacy
        )

        async with checkpoint.held_qualification_checkpoint_0056_v1(
            selected, session, control_scope, roles=original_roles
        ) as held:
            trace.clear()
            if profile is profiles.DB0058 and sql_result:
                await configuration.require_initial_configuration_checkpoint_v55(
                    repository, session, scope, row, _held0056=held
                )
                assert trace.index("catalog") < trace.index("sql")
                assert "held" in trace[trace.index("sql") + 1 :]

                rows = {}
                for label, _, statement in config_repository.schema.source_descriptor():
                    name = statement.split("(", 1)[0].rsplit(".", 1)[1]
                    rows[name] = (
                        statement.split("$f$")[1],
                        False,
                        False,
                        "plpgsql" if label in ("guard", "fence") else "sql",
                        ["search_path=pg_catalog, public, pg_temp"],
                    )
                seen = []

                async def function_rows(statement, parameters):
                    assert "p.prosrc,p.prosecdef,p.proleakproof" in str(statement)
                    name = parameters["name"]
                    seen.append(name)
                    return SimpleNamespace(all=lambda: [rows[name]])

                with monkeypatch.context() as reader:
                    reader.setattr(session, "execute", function_rows)
                    assert (
                        await config_repository.verify_actual_configuration_catalog_v1(
                            session, _held0056=held
                        )
                        is catalog
                    )
                    assert len(seen) == len(set(seen)) == len(rows) == 5
                    first = seen[0]
                    rows[first] = (
                        "different immutable function body",
                        *rows[first][1:],
                    )
                    with pytest.raises(
                        config_repository.NativeConfigurationRepositoryError
                    ):
                        await config_repository.verify_actual_configuration_catalog_v1(
                            session, _held0056=held
                        )
            else:
                with pytest.raises(checkpoint.ledger.QualificationLedgerError):
                    await configuration.require_initial_configuration_checkpoint_v55(
                        repository, session, scope, row, _held0056=held
                    )
                assert ("sql" in trace) is (profile is profiles.DB0058)

        trace.clear()
        with pytest.raises(checkpoint.ledger.QualificationLedgerError):
            await configuration.require_initial_configuration_checkpoint_v55(
                repository, session, scope, row, _held0056=held
            )
        assert "sql" not in trace
        legacy.assert_not_awaited()
    await engine.dispose()
