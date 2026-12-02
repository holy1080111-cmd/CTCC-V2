"""Declared synthetic OCO DATA; no venue, source admission or SQL permission."""

import copy
from dataclasses import replace
from datetime import timedelta
from urllib.parse import urlencode, urlsplit

import pytest

from app.domain import native_protective_hold_schema_v58 as schema
from app.domain.source_primitives import canonical, decode
from app.exchange.okx import native_reconciliation_observation_v1 as read
from app.trade_qualification import native_close_contracts_v1 as clock
from app.trade_qualification import native_protective_exit_facts_v1 as exit_facts
from app.trade_qualification import native_reconciliation_facts_v1 as facts
from tests.unit.test_native_close_contracts_v1 import fresh_preflight
from tests.unit.test_native_close_final_facts_v1 import terminal
from tests.unit.test_native_ledger_contracts_v2 import (
    synthetic as synthetic,  # noqa: PLC0414 -- pytest fixture reexport.
)
from tests.unit.test_native_reconciliation_facts_v1 import changed
from tests.unit.test_native_reconciliation_facts_v1 import (
    target as target,  # noqa: PLC0414 -- pytest fixture reexport.
)


def protected_open(target, *, original=None):
    """Declare a fresh open hold with the original live OCO and closed fill chains."""
    original, current = fresh_preflight(target, original=original)
    mark = facts.rows(current[1][1])[0]["avgPx"]
    current = changed(current, "positions", lambda rows: rows[0].update(markPx=mark))
    current = changed(
        current, "account_risk", lambda rows: rows[0]["posData"][0].update(markPx=mark)
    )
    config = current[0][1]
    active = next(
        page for role, page in current if role == "algo_oco" and facts.rows(page)
    )
    selectors = (
        ("protected_selector_config", config.path, {}, config.raw_body),
        (
            "protected_selector_algo",
            "/api/v5/trade/order-algo",
            {"algoId": facts.rows(active)[0]["algoId"]},
            active.raw_body,
        ),
    )
    prefix = []
    for index, (role, path, query, raw) in enumerate(selectors):
        offset_ms = (index - len(selectors)) * 10
        wall_offset = timedelta(milliseconds=offset_ms)
        monotonic_offset = offset_ms * 1_000_000
        parameters = read.checked_query(path, query)
        prefix.append(
            (
                role,
                replace(
                    config,
                    path=path,
                    parameters=parameters,
                    request_url=target.origin
                    + path
                    + ("?" + urlencode(parameters) if parameters else ""),
                    started_at=config.started_at + wall_offset,
                    headers_at=config.headers_at + wall_offset,
                    eof_at=config.eof_at + wall_offset,
                    started_monotonic_ns=config.started_monotonic_ns + monotonic_offset,
                    headers_monotonic_ns=config.headers_monotonic_ns + monotonic_offset,
                    eof_monotonic_ns=config.eof_monotonic_ns + monotonic_offset,
                    raw_body=raw,
                ),
            )
        )
    return original, (*prefix, *current)


def protective_terminal(target, *, original=None):
    original, _, _, old = terminal(target, original=original)
    entry = next(
        facts.rows(page)[0] for role, page in old if role == "entry_order_before"
    )
    child = next(
        facts.rows(page)[0] for role, page in old if role == "close_order_before"
    )
    entry_time = min(
        int(row["fillTime"])
        for role, page in original
        if role in {"fills_recent", "fills_history"}
        for row in facts.rows(page)
    )
    base = old[0][1].started_at
    end = str(clock._milliseconds(base))
    sequence = []
    for role, page in old:
        rows = copy.deepcopy(facts.rows(page))
        path, query = page.path, dict(page.parameters)
        if role == "original_protection_detail":
            for row in rows:
                row.update(
                    state="effective",
                    actualSide="tp",
                    failCode="",
                    ordIdList=[child["ordId"]],
                    ordId=child["ordId"],
                    subAlgoIdList=[],
                    actualPx=child["avgPx"],
                    actualSz=child["sz"],
                    triggerTime=str(int(child["cTime"]) - 1),
                )
            sequence.append(("protection_before", path, query, rows))
            continue
        if role == "bills":
            sequence.extend(
                (
                    name,
                    route,
                    {
                        "begin": str(entry_time),
                        "end": end,
                        "limit": "100",
                    },
                    [],
                )
                for name, route in (
                    ("exit_bills_recent", "/api/v5/account/bills"),
                    ("exit_bills_archive", "/api/v5/account/bills-archive"),
                )
            )
            continue
        role = (
            role.replace("close_order", "exit_order")
            .replace("close_fills", "exit_fills")
            .replace("final_fills_recent_all", "exit_all_fills_recent")
            .replace("final_fills_history_all", "exit_all_fills_history")
        )
        if role.startswith("exit_order"):
            query = {"instId": entry["instId"], "ordId": child["ordId"]}
            for row in rows:
                row["algoId"] = "8001"
        if role.startswith("exit_all_fills"):
            query = {key: value for key, value in query.items() if key != "instId"}
            query.update(begin=str(entry_time), end=end)
        sequence.append((role, path, query, rows))
    protection = next(item for item in sequence if item[0] == "protection_before")
    sequence.insert(len(sequence) - 1, ("protection_after", *protection[1:]))
    configuration = next(item for item in sequence if item[0] == "config_before")
    sequence[0:0] = [
        ("protected_selector_config", *configuration[1:]),
        ("protected_selector_algo", *protection[1:]),
    ]
    result = []
    for index, (role, path, query, rows) in enumerate(sequence):
        started, mono = (
            base + timedelta(milliseconds=index * 10),
            old[0][1].started_monotonic_ns + index * 10_000_000,
        )
        result.append(
            (
                role,
                read.DemoReconciliationObservationV1(
                    path,
                    read.checked_query(path, query),
                    target.origin + path + ("?" + urlencode(query) if query else ""),
                    "f" * 64,
                    "d" * 64,
                    started,
                    mono,
                    started + timedelta(milliseconds=1),
                    mono + 1_000_000,
                    started + timedelta(milliseconds=2),
                    mono + 2_000_000,
                    200,
                    (),
                    canonical({"code": "0", "data": rows}),
                    "b" * 64,
                    urlsplit(target.origin).hostname,
                ),
            )
        )
    return original, tuple(result)


def mutate(observations, role, key, value):
    result = []
    for current, page in observations:
        if current == role:
            body = decode(page.raw_body)
            for row in body["data"]:
                row[key] = value
            page = replace(page, raw_body=canonical(body))
        result.append((current, page))
    return tuple(result)


def _change_query(observations, roles, key, value):
    updated = []
    for role, page in observations:
        query = dict(page.parameters)
        if role in roles and key in query:
            query[key] = value
            parameters = read.checked_query(page.path, query)
            page = replace(
                page,
                parameters=parameters,
                request_url=page.request_url.partition("?")[0]
                + "?"
                + urlencode(parameters),
            )
        updated.append((role, page))
    return tuple(updated)


def _open_refusal(target, original, current):
    # Each fault preserves the ordinary current fill/protection assessment.
    core = tuple(
        item for item in current[2:] if item[0] not in clock.POSITION_FILL_WINDOW_ROLES
    )
    assert facts.assess_native_reconciliation_v1(target, core).filled_and_protected
    with pytest.raises(facts.NativeReconciliationFactsError):
        exit_facts.assess_open_original_protection_v1(target, original, current)


def test_original_active_oco_readback_is_data_only_and_retains_risk(target):
    original, current = protected_open(target)
    # Model a fresh host monotonic epoch after restart. Wall ordering and
    # monotonic ordering within each capture are still strictly causal.
    first_monotonic = current[0][1].started_monotonic_ns
    restarted = tuple(
        (
            role,
            replace(
                page,
                started_monotonic_ns=page.started_monotonic_ns - first_monotonic,
                headers_monotonic_ns=page.headers_monotonic_ns - first_monotonic,
                eof_monotonic_ns=page.eof_monotonic_ns - first_monotonic,
            ),
        )
        for role, page in current
    )
    result = exit_facts.assess_open_original_protection_v1(target, original, restarted)
    document = decode(result.receipt_json)
    assert document["version"] == "ctcc.native_original_protected_open_data.v2"
    assert document["classification"] == "original_position_protected_hold_retained"
    assert document["reservation_id"] == target.reservation_id
    assert document["risk_hold_retained"] is True
    assert (
        result.release_authority
        is result.execution_authority
        is result.order_retry_authority
        is document["release_authority"]
        is document["execution_authority"]
        is document["order_retry_authority"]
        is False
    )


def test_live_selector_body_cannot_substitute_a_new_algo_for_the_original(target):
    original, current = protected_open(target)
    current = mutate(current, "protected_selector_algo", "algoId", "8002")
    current = mutate(current, "algo_oco", "algoId", "8002")
    current = _change_query(current, {"algo_oco"}, "after", "8002")
    _open_refusal(target, original, current)


def test_open_oco_cannot_reattribute_an_internally_consistent_new_entry_order(target):
    original, current = protected_open(target)
    roles = {"fills_recent", "fills_history"}
    for role in (
        roles | clock.POSITION_FILL_WINDOW_ROLES | {"order_before", "order_after"}
    ):
        current = mutate(current, role, "ordId", "10009")
    current = _change_query(current, roles, "ordId", "10009")
    _open_refusal(target, original, current)


def test_open_oco_cannot_shift_the_original_entry_creation_time(target):
    original, current = protected_open(target)
    created = int(facts.rows(original[1][1])[0]["cTime"])
    for role in ("order_before", "order_after"):
        current = mutate(current, role, "cTime", str(created - 1))
    current = _change_query(
        current, clock.POSITION_FILL_WINDOW_ROLES, "begin", str(created - 2)
    )
    _open_refusal(target, original, current)


@pytest.mark.parametrize(("key", "value"), [("posId", "5002"), ("markPx", "1")])
def test_open_oco_rejects_position_replacement_or_mark_outside_bracket(
    target, key, value
):
    original, current = protected_open(target)
    current = mutate(current, "positions", key, value)
    current = changed(
        current, "account_risk", lambda rows: rows[0]["posData"][0].update({key: value})
    )
    _open_refusal(target, original, current)


def test_open_oco_cannot_change_original_fill_rows_even_with_matching_current_window(
    target,
):
    original, current = protected_open(target)
    for role in {"fills_recent", "fills_history"} | clock.POSITION_FILL_WINDOW_ROLES:
        current = mutate(current, role, "tradeId", "7002")
    _open_refusal(target, original, current)


def test_active_oco_with_triggered_child_cannot_be_read_back_as_original_hold(target):
    original, current = protected_open(target)
    current = mutate(current, "protected_selector_algo", "ordIdList", ["10002"])
    current = mutate(current, "algo_oco", "ordIdList", ["10002"])
    _open_refusal(target, original, current)


def test_open_oco_rejects_overlapping_original_and_current_capture_waves(target):
    original, current = protected_open(target)
    offset = (
        current[0][1].started_at - original[-1][1].eof_at + timedelta(milliseconds=1)
    )
    original = tuple(
        (
            role,
            replace(
                page,
                started_at=page.started_at + offset,
                headers_at=page.headers_at + offset,
                eof_at=page.eof_at + offset,
            ),
        )
        for role, page in original
    )
    assert facts.assess_native_reconciliation_v1(target, original).filled_and_protected
    _open_refusal(target, original, current)


@pytest.mark.parametrize(
    "roles", ({"protected_selector_algo"}, None), ids=("mixed_session", "old_session")
)
def test_open_oco_requires_one_fresh_session_for_the_entire_wave(target, roles):
    original, current = protected_open(target)
    original_session = original[0][1].read_session_id
    changed_session = tuple(
        (
            role,
            replace(page, read_session_id=original_session)
            if roles is None or role in roles
            else page,
        )
        for role, page in current
    )
    _open_refusal(target, original, changed_session)


def test_open_oco_does_not_ignore_foreign_fills_or_incomplete_window(target):
    original, current = protected_open(target)
    foreign = current
    for role in clock.POSITION_FILL_WINDOW_ROLES:
        foreign = mutate(foreign, role, "ordId", "10009")
    incomplete = tuple(
        (role, page)
        for role, page in current
        if role != "close_fills_history_all" or facts.rows(page)
    )
    for bad in (foreign, incomplete):
        _open_refusal(target, original, bad)


def test_original_oco_child_fill_is_data_and_preserves_unknown_metrics(target):
    original, observed = protective_terminal(target)
    result = exit_facts.assess_original_protective_exit_v1(target, original, observed)
    document = decode(result.receipt_json)
    assert document["classification"] == "original_oco_full_exit_flat"
    assert (
        document["metrics_complete"] is False
        and document["mfe"] is document["mae"] is None
    )
    assert (
        result.execution_authority
        is result.order_retry_authority
        is result.release_authority
        is False
    )


@pytest.mark.parametrize(
    "role,key,value",
    [
        ("protection_before", "algoId", "9999"),
        ("protection_before", "state", "canceled"),
        ("protection_before", "actualSide", ""),
        ("protection_before", "tpTriggerPxType", "last"),
        ("protection_before", "ordIdList", ["10002", "10003"]),
        ("protection_before", "subAlgoIdList", ["20001"]),
        ("exit_order_before", "algoId", "9999"),
        ("exit_order_before", "posSide", "foreign"),
        ("exit_order_before", "state", "partially_filled"),
        ("exit_fills_recent", "fillSz", "0.001"),
        ("exit_fills_recent", "feeCcy", "BTC"),
        ("exit_all_fills_history", "ordId", "10099"),
    ],
)
def test_changed_split_partial_or_foreign_exit_keeps_unknown(target, role, key, value):
    original, observed = protective_terminal(target)
    with pytest.raises(facts.NativeReconciliationFactsError):
        exit_facts.assess_original_protective_exit_v1(
            target, original, mutate(observed, role, key, value)
        )


def test_missing_funding_chain_and_missing_full_account_are_not_empty(target):
    original, observed = protective_terminal(target)
    for omitted in ("exit_bills_archive", "positions", "exit_all_fills_recent"):
        with pytest.raises(facts.NativeReconciliationFactsError):
            exit_facts.assess_original_protective_exit_v1(
                target, original, tuple(row for row in observed if row[0] != omitted)
            )


def test_additive_schema_keeps_exact_ancestor_and_no_own_close_substitute():
    assert (
        schema.CURRENT_SQL.replace(schema._BRANCH, "", 1) == schema.ancestor.CURRENT_SQL
    )
    assert len(schema.statements()) == 3
    assert "ctcc.native_controlled_close_intent.v1" in schema.PREDICATE_SQL
    assert "EXCEPTION WHEN OTHERS THEN RETURN false" in schema.PREDICATE_SQL
    assert (
        "FOR q IN SELECT * FROM public.qualification_submission_outcomes"
        in schema.PREDICATE_SQL
    )
    assert "qualification_native_manifest_v55" in schema.PREDICATE_SQL
    assert "exit_all_fills_history" in schema.PREDICATE_SQL
    with pytest.raises(ValueError):
        schema.trigger_sql(schema.ancestor.CURRENT_SQL + " ")
