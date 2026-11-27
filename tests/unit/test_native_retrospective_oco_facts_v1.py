"""Declared terminal records only. No historical active evidence or authority."""

from dataclasses import replace
from datetime import timedelta
from urllib.parse import urlencode

import pytest

from app.domain.source_primitives import canonical, decode
from app.trade_evidence import native_closed_forensics_v55 as forensics
from app.trade_evidence.native_forensics_v2 import NativeForensicsError
from app.trade_qualification import control_bound_ledger as bound
from app.trade_qualification import demo_control as control
from app.trade_qualification import native_close_contracts_v1 as chronology
from app.trade_qualification import native_reconciliation_facts_v1 as facts
from app.trade_qualification import native_retrospective_oco_facts_v1 as retrospective
from tests.unit.test_native_ledger_contracts_v2 import (
    synthetic as synthetic,  # noqa: PLC0414 -- pytest fixture reexport.
)
from tests.unit.test_native_protective_exit_facts_v1 import protective_terminal
from tests.unit.test_native_reconciliation_facts_v1 import data as original_pages
from tests.unit.test_native_reconciliation_facts_v1 import (
    target as target,  # noqa: PLC0414 -- pytest fixture reexport.
)

_PARENTS = ("order_before", "order_after", "retrospective_parent_by_id")
_ALGOS = ("retrospective_algo_by_client", "protection_after")
_CHILDREN = ("exit_order_before", "exit_order_after")


@pytest.fixture
def marked_target(target):
    saved = decode(target.intent_json.encode())
    inner, _ = bound.replay_submission_intent(
        saved["intent_json"], target.request, expected_sha256=saved["intent_sha256"]
    )
    marked = bound.build_control_bound_normal_protected_entry_intent_v1(
        target.request,
        inner,
        saved["reservation_binding_json"],
        control.decode(saved["consume_control_state_json"]),
        saved["consume_control_event_sha256"],
        operator_request_sha256="a" * 64,
    )
    return replace(
        target, intent_json=marked.canonical_json, intent_sha256=marked.sha256
    )


def _page(page, role, rows, *, query=None):
    query = dict(page.parameters) if query is None else query
    origin = page.request_url.split(page.path, 1)[0]
    return role, replace(
        page,
        parameters=tuple(sorted(query.items())),
        request_url=origin + page.path + ("?" + urlencode(query) if query else ""),
        raw_body=canonical({"code": "0", "data": rows}),
    )


def declared_retrospective_records(marked_target):
    # Borrow the declared terminal fixture's raw records only. The assessor
    # receives one newly framed batch and never sees an active OCO snapshot.
    original = original_pages(
        marked_target, filled=True, exact_outgoing_query=True, dispatch_interval_ms=10
    )
    _, terminal = protective_terminal(marked_target, original=original)
    groups = {}
    for role, page in terminal:
        groups.setdefault(role, []).append(page)
    sample = terminal[0][1]
    config = facts.rows(groups["config_before"][0])
    parent = facts.rows(groups["entry_order_before"][0])[0]
    inner = decode(decode(marked_target.intent_json.encode())["intent_json"].encode())
    bracket = inner["exact_order"]["attachAlgoOrds"][0]
    parent["attachAlgoOrds"] = [{**bracket, "attachAlgoId": "4211", "failCode": ""}]
    algo = facts.rows(groups["protection_before"][0])[0]
    algo.pop("ordId")  # The deprecated field is absent. ordIdList is authoritative.
    algo["actualPx"] = ""  # Observed order price is unnecessary for realized VWAP.
    children = []
    for role in _CHILDREN:
        page = groups[role][0]
        child = facts.rows(page)[0]
        child["algoClOrdId"] = algo["algoClOrdId"]
        children.append(_page(page, role, [child]))
    batch = [_page(groups["config_before"][0], "config_before", config)]
    parent_source = groups["entry_order_before"][0]
    batch.append(_page(parent_source, "order_before", [parent]))
    for role in ("entry_fills_recent", "entry_fills_history"):
        batch.extend((role.removeprefix("entry_"), page) for page in groups[role])
    for role in (
        "balance",
        "positions",
        "account_risk",
        "pending_orders",
        *("algo_" + kind for kind in facts.read.ALGO_TYPES),
        "leverage",
    ):
        batch.extend((role, page) for page in groups[role])
    batch.extend(
        (
            _page(parent_source, "order_after", [parent]),
            _page(groups["config_after"][0], "config_after", config),
            _page(
                parent_source,
                "retrospective_parent_by_id",
                [parent],
                query={"instId": parent["instId"], "ordId": parent["ordId"]},
            ),
            _page(
                groups["protection_before"][0],
                "retrospective_algo_by_client",
                [algo],
                query={"algoClOrdId": algo["algoClOrdId"]},
            ),
            children[0],
        )
    )
    for role in (
        "exit_fills_recent",
        "exit_fills_history",
        "exit_all_fills_recent",
        "exit_all_fills_history",
        "exit_bills_recent",
        "exit_bills_archive",
    ):
        for page in groups[role]:
            query = dict(page.parameters)
            if "begin" in query:
                query["begin"] = parent["cTime"]
            batch.append(_page(page, role, facts.rows(page), query=query))
    batch.extend(
        (
            children[1],
            _page(groups["protection_after"][0], "protection_after", [algo]),
            _page(groups["config_after"][0], "retrospective_config_after", config),
        )
    )
    framed = []
    for index, (role, page) in enumerate(batch):
        start = sample.started_at + timedelta(milliseconds=10 * index)
        mono = sample.started_monotonic_ns + 10_000_000 * index
        framed.append(
            (
                role,
                replace(
                    page,
                    started_at=start,
                    headers_at=start + timedelta(milliseconds=1),
                    eof_at=start + timedelta(milliseconds=2),
                    started_monotonic_ns=mono,
                    headers_monotonic_ns=mono + 1_000_000,
                    eof_monotonic_ns=mono + 2_000_000,
                ),
            )
        )
    return tuple(framed)


@pytest.fixture
def records(marked_target):
    return declared_retrospective_records(marked_target)


def _mutate(records, roles, edit):
    result = []
    for role, page in records:
        if role in roles:
            rows = facts.rows(page)
            for row in rows:
                edit(row)
            result.append(_page(page, role, rows))
        else:
            result.append((role, page))
    return tuple(result)


def test_retrospective_fixture_finishes_within_native_dispatch_budget(
    marked_target, records
):
    # Pure unit templates have a longer intent lifetime than the PG fixture.
    # This bound isolates the fixture's added dispatch time in either case.
    duration = records[-1][1].eof_at - marked_target.request.origin.deadline
    assert timedelta(0) < duration < timedelta(seconds=10)


def test_retrospective_original_oco_uses_terminal_chain_and_keeps_prior_state_unknown(
    marked_target, records
):
    result = retrospective.assess_retrospective_original_oco_exit_v1(
        marked_target, records
    )
    document = decode(result.receipt_json)
    assert type(result) is retrospective.NativeRetrospectiveOCOExitAssessmentV1
    assert document["version"] == retrospective.VERSION
    assert document["classification"] == retrospective.CLASSIFICATION
    assert document["intent_sha256"] == marked_target.intent_sha256
    assert (
        document["entry_order_id"],
        document["protection_algo_id"],
        document["child_order_id"],
    ) == ("10001", "8001", "10002")
    assert (
        document["prior_active_protection_state"]
        is document["mfe"]
        is document["mae"]
        is None
    )
    assert (
        result.execution_authority
        is result.order_retry_authority
        is result.release_authority
        is document["source_authenticity_verified"]
        is False
    )
    observed_actual_px = _mutate(records, _ALGOS, lambda row: row.update(actualPx="0"))
    same = retrospective.assess_retrospective_original_oco_exit_v1(
        marked_target, observed_actual_px
    )
    assert same.receipt_json == result.receipt_json


def test_unmarked_original_intent_cannot_use_retrospective_oco_path(target, records):
    with pytest.raises(facts.NativeReconciliationFactsError):
        retrospective.assess_retrospective_original_oco_exit_v1(target, records)


def test_retrospective_forensics_replays_terminal_fills_without_claiming_active_hold(
    marked_target, records
):
    result = forensics.reconstruct_native_retrospective_oco_forensics_v59(
        marked_target, records
    )
    assert type(result) is forensics.NativeRetrospectiveOCOForensicsDataV59
    document = decode(result.receipt_json)
    assert document["version"] == forensics.RETROSPECTIVE_FORENSICS_VERSION
    assert document["report_id"] == marked_target.request.origin.candidate.report_id
    assert document["g12_report_sha256"] == marked_target.request.origin.report_sha256
    assert document["r7_proof_sha256"] == marked_target.request.r7_proof_sha256
    assert document["terminal_assessment_json"].encode() == (
        retrospective.assess_retrospective_original_oco_exit_v1(
            marked_target, records
        ).receipt_json
    )
    assert document["original_entry_forensics_sha256"] is None
    assert document["prior_active_protection_state"] is None
    assert document["holding_duration_ms"] > 0
    assert (
        document["posted_funding_basis"] == "bill_generation_cashflow_not_accrual_time"
    )
    assert len({link["fill_evidence_id"] for link in document["source_links"]}) == 2
    assert result.analysis.position_status == "flat"
    assert result.analysis.exit_reason == "take_profit"
    assert result.analysis.gross_realized_pnl.value == 0
    assert result.analysis.metrics_complete is False
    assert result.analysis.funding.value is result.analysis.pnl.value is None
    assert result.analysis.mfe.value is result.analysis.mae.value is None
    assert result.report_eligible is result.execution_authority is False
    assert (
        forensics.reconstruct_native_retrospective_oco_forensics_v59(
            marked_target, records
        ).receipt_json
        == result.receipt_json
    )


def test_retrospective_forensics_counts_each_fill_fee_and_rebate_once(
    marked_target, records
):
    fills = (
        "fills_recent",
        "fills_history",
        "exit_fills_recent",
        "exit_fills_history",
        "exit_all_fills_recent",
        "exit_all_fills_history",
    )
    rates = {"10001": "0.002", "10002": "-0.012"}
    observed = _mutate(records, fills, lambda row: row.update(fee=rates[row["ordId"]]))
    result = forensics.reconstruct_native_retrospective_oco_forensics_v59(
        marked_target, observed
    )
    document = decode(result.receipt_json)
    assert document["fees_debited_signed"] == {"numerator": "-3", "denominator": "250"}
    assert document["rebates_credited_signed"] == {
        "numerator": "1",
        "denominator": "500",
    }
    assert len(result.analysis.inputs.cashflows) == 2
    assert result.analysis.fees.numerator == "-1"
    assert result.analysis.fees.denominator == "100"
    assert result.analysis.pnl.value is None


@pytest.mark.parametrize("omitted", ("exit_bills_archive", "exit_all_fills_history"))
def test_retrospective_forensics_refuses_missing_terminal_source(
    marked_target, records, omitted
):
    incomplete = tuple(item for item in records if item[0] != omitted)
    with pytest.raises(
        NativeForensicsError, match="^native_closed_forensics_reconstruction_invalid$"
    ):
        forensics.reconstruct_native_retrospective_oco_forensics_v59(
            marked_target, incomplete
        )


@pytest.mark.parametrize(
    ("roles", "edit"),
    (
        (_PARENTS, lambda row: row.pop("attachAlgoOrds")),
        (
            _PARENTS,
            lambda row: row["attachAlgoOrds"][0].update(attachAlgoClOrdId="Foreign123"),
        ),
        (_ALGOS, lambda row: row.update(tpTriggerPxType="last")),
        (_ALGOS, lambda row: row.update(ordIdList=["10002", "10003"])),
        (_ALGOS, lambda row: row.update(triggerTime=str(int(row["cTime"]) - 1))),
        (_CHILDREN, lambda row: row.update(algoClOrdId="Foreign123")),
        (_CHILDREN, lambda row: row.update(state="partially_filled")),
        (("exit_all_fills_history",), lambda row: row.update(ordId="99999")),
        (("retrospective_config_after",), lambda row: row.update(mainUid="99999999")),
    ),
)
def test_retrospective_oco_refuses_mismatched_graph_and_population(
    marked_target, records, roles, edit
):
    with pytest.raises(facts.NativeReconciliationFactsError):
        retrospective.assess_retrospective_original_oco_exit_v1(
            marked_target, _mutate(records, roles, edit)
        )


def test_retrospective_oco_refuses_original_deadline_and_missing_bill_chain(
    marked_target, records
):
    deadline = str(chronology._milliseconds(marked_target.request.origin.deadline))
    late_parent = _mutate(records, _PARENTS, lambda row: row.update(cTime=deadline))
    missing = tuple(
        (role, page) for role, page in records if role != "exit_bills_archive"
    )
    for changed in (late_parent, missing):
        with pytest.raises(facts.NativeReconciliationFactsError):
            retrospective.assess_retrospective_original_oco_exit_v1(
                marked_target, changed
            )
