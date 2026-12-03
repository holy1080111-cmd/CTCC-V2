"""Synthetic local journal DATA and refusal tests; no API/venue/SQL requests."""

from datetime import UTC, datetime, timedelta

import pytest
from pydantic import ValidationError

from app.demo_automation import DemoAutomationSafetyError
from app.demo_automation import native_journal_readout_v1 as journal
from app.demo_automation.native_journal_models_v1 import NativeJournalReadoutV1
from app.domain.native_leverage_configuration_schema_v55 import ACTIVE_PHASES

NOW = datetime(2026, 11, 20, tzinfo=UTC)


def empty():
    return {
        "observed_at": NOW,
        "total_native": 0,
        "unresolved_native": 0,
        "unresolved_other": 0,
        "pending_leverage_configurations": [],
        "entries": [],
    }


def item(state="uncertain", revision=3):
    return {
        "reservation_id": "a" * 64,
        "report_id": "declared-synthetic-journal",
        "instrument_id": "BTC-USDT-SWAP",
        "direction": "long",
        "local_state": state,
        "state_revision": revision,
        "created_at": (NOW - timedelta(seconds=10)).isoformat(),
        "updated_at": NOW.isoformat(),
        "deadline": (NOW + timedelta(seconds=10)).isoformat(),
    }


def test_observed_local_empty_is_data_and_never_exchange_flatness():
    value = journal._readout(empty(), uid="730058", head="0058", limit=20)
    assert value.total_native == value.unresolved_native == value.unresolved_other == 0
    assert value.entries == () and value.truncated is False
    assert (
        value.account_complete
        is value.execution_authority
        is value.order_retry_authority
        is False
    )
    assert "730058" not in value.model_dump_json()


def test_journal_summary_counts_all_active_leverage_configurations_for_the_exact_uid():
    expected = ",".join(f"'{phase}'" for phase in ACTIVE_PHASES)
    statement = " ".join(str(journal._QUERY).split())
    assert (
        "FROM public.qualification_leverage_configuration_intents_v1 "
        "WHERE environment='demo' AND account_id=:uid "
        f"AND phase IN ({expected})"
    ) in statement
    assert (
        "(SELECT count(*) FROM pending_configuration) AS unresolved_other" in statement
    )
    assert "jsonb_agg(to_jsonb(pending_configuration))" in statement


def _configuration(phase):
    return {
        "intent_id": "e" * 64,
        "instrument_id": "BTC-USDT-SWAP",
        "phase": phase,
        "recorded_at": (NOW - timedelta(seconds=15)).isoformat(),
        "original_expires_at": (NOW - timedelta(seconds=5)).isoformat(),
    }


@pytest.mark.parametrize("phase", ACTIVE_PHASES)
def test_v2_exposes_only_the_local_pending_configuration_and_preserves_expired_rows(
    phase,
):
    data = {
        **empty(),
        "unresolved_other": 1,
        "pending_leverage_configurations": [_configuration(phase)],
    }
    result = journal._readout(data, uid="730058", head="0058", limit=20, version="2")
    assert result.schema_version == "ctcc.native_journal_readout.v2"
    [pending] = result.pending_leverage_configurations
    assert pending.phase == phase
    assert pending.intent_id == "e" * 64
    assert pending.original_expires_at < result.observed_at
    assert result.entries == ()
    assert not result.execution_authority and not result.order_retry_authority
    assert "730058" not in result.model_dump_json()

    legacy = journal._readout(data, uid="730058", head="0058", limit=20)
    assert legacy.schema_version == "ctcc.native_journal_readout.v1"
    assert legacy.unresolved_other == result.unresolved_other == 1
    assert "pending_leverage_configurations" not in legacy.model_dump()
    assert data["pending_leverage_configurations"] == [_configuration(phase)]


@pytest.mark.parametrize("version", ("1", "2"))
def test_query_projection_requires_the_exact_sql_columns(version):
    missing = empty()
    del missing["pending_leverage_configurations"]
    extra = {**empty(), "unknown_column": []}
    for raw in (missing, extra):
        with pytest.raises(DemoAutomationSafetyError):
            journal._readout(raw, uid="730058", head="0058", limit=20, version=version)


@pytest.mark.parametrize(
    "pending,count",
    (
        (None, 0),
        ([_configuration("prepared")], 0),
        ([_configuration("prepared"), _configuration("verified")], 2),
        ([_configuration("not_sent")], 1),
        (
            [
                {
                    **_configuration("prepared"),
                    "recorded_at": (NOW + timedelta(seconds=1)).isoformat(),
                }
            ],
            1,
        ),
        ([{**_configuration("prepared"), "account_id": "730058"}], 1),
    ),
)
def test_v2_rejects_inconsistent_configuration_projection(pending, count):
    data = {
        **empty(),
        "unresolved_other": count,
        "pending_leverage_configurations": pending,
    }
    with pytest.raises((DemoAutomationSafetyError, ValidationError)):
        journal._readout(data, uid="730058", head="0058", limit=20, version="2")


def test_other_unresolved_journal_work_is_not_hidden_by_native_only_listing():
    value = journal._readout(
        {
            **empty(),
            "total_native": 1,
            "unresolved_native": 1,
            "unresolved_other": 2,
            "entries": [item()],
        },
        uid="730058",
        head="0058",
        limit=20,
    )
    assert value.unresolved_native + value.unresolved_other == 3
    assert value.entries[0].protection_status == "NOT_RECHECKED"
    assert value.entries[0].reservation_id == "a" * 64


@pytest.mark.parametrize(
    "key,value",
    (
        ("entries", None),
        ("total_native", None),
        ("total_native", False),
        ("unresolved_native", -1),
        ("unresolved_other", None),
        ("pending_leverage_configurations", None),
    ),
)
def test_unknown_or_malformed_counts_never_become_zero_or_empty(key, value):
    with pytest.raises((DemoAutomationSafetyError, ValidationError)):
        journal._readout({**empty(), key: value}, uid="730058", head="0058", limit=20)


@pytest.mark.parametrize("mutation", ("missing_row", "duplicate", "revision", "future"))
def test_missing_duplicate_conflicting_and_future_local_rows_refuse(mutation):
    raw = {**empty(), "total_native": 1, "unresolved_native": 1, "entries": [item()]}
    if mutation == "missing_row":
        raw["entries"] = []
    elif mutation == "duplicate":
        raw["entries"] = [item(), item()]
        raw["total_native"] = 2
    elif mutation == "revision":
        raw["entries"][0]["state_revision"] = 4
    else:
        raw["entries"][0]["updated_at"] = (NOW + timedelta(seconds=1)).isoformat()
    with pytest.raises(ValidationError):
        journal._readout(raw, uid="730058", head="0058", limit=20)


def test_truncated_listing_remains_explicit_and_has_no_authority_flags():
    value = journal._readout(
        {**empty(), "total_native": 2, "unresolved_native": 2, "entries": [item()]},
        uid="730058",
        head="0058",
        limit=1,
    )
    assert value.truncated is True
    assert len(value.entries) == 1 and value.total_native == 2
    for field in ("account_complete", "execution_authority", "order_retry_authority"):
        for changed in (True, 0, None):
            wire = value.model_dump(mode="json", round_trip=True)
            wire[field] = changed
            import json

            with pytest.raises(ValidationError):
                NativeJournalReadoutV1.model_validate_json(
                    json.dumps(wire), strict=True
                )


def test_query_is_one_scoped_statement_with_no_order_or_database_mutation():
    sql = str(journal._QUERY)
    assert ":uid" in sql and ":limit" in sql
    assert "environment='demo'" in sql and "settlement_currency='USDT'" in sql
    assert "IS DISTINCT FROM 'ctcc-reservation-request-native-v4'" in sql
    assert not any(
        word in sql.upper().split()
        for word in ("INSERT", "UPDATE", "DELETE", "TRUNCATE", "CALL", "GRANT")
    )


def test_new_readout_compiled_source_guard_has_no_submission_capability():
    journal._NATIVE_GUARD()


def test_writer_route_uses_direct_tls_pin_and_never_the_factory_identity_tuple(
    monkeypatch,
):
    # Mock DATA routing only. Actual restricted TLS/catalog verification runs
    # separately in the public58 PostgreSQL cases, without patched observers.
    selected, factory, engine = object(), object(), object()
    names = ("synthetic_writer", "synthetic_custody", "synthetic_reader")
    factory_routes = (("factory-w",), ("factory-c",), ("factory-r",))
    direct_route = ("postgresql+asyncpg", "declared-db", 5432, "declared-db")
    calls = []

    def factories(value):
        assert value is selected
        calls.append("factory-identity")
        return factory, engine, names, factory_routes

    def direct(value):
        assert value is engine
        calls.append("direct-tls-route")
        return direct_route

    with monkeypatch.context() as patch:
        patch.setattr(journal.database, "_factory_pins", factories)
        patch.setattr(journal.database.locked, "_direct_tls_route", direct)
        actual = journal._local_writer_pins_v1(selected)
    assert actual == (factory, engine, names, direct_route)
    assert actual[3] is direct_route and actual[3] is not factory_routes
    assert calls == ["factory-identity", "direct-tls-route"]
