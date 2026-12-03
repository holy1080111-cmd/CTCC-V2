"""Fresh declared source replay only; no native/PG/account acceptance credit."""

import json
import re
from datetime import UTC, datetime, timedelta

import pytest

from app.domain.source_primitives import sha
from app.trade_qualification import account_lifecycle_history as lifecycle
from app.trade_qualification import account_original_raw_proof_bank_v1 as bank
from tests.unit import test_account_original_balance_measurement_v1 as original

pytestmark = pytest.mark.asyncio


def _consume(sources, batches):
    value = bank.OriginalAccountRawProofBankAccumulatorV1(scope=original.SCOPE)
    for (chain, reference), batch in zip(sources, batches, strict=True):
        value.consume_current(
            chain=chain,
            reference=reference,
            batch=batch,
            witnesses=original.batches_fixture.original_witnesses(sources, batch),
        )
    return value


def _finish(value, batches, *, head=None):
    return value.finish(
        expected_through=len(batches),
        expected_head=batches[-1].event_sha256 if head is None else head,
        checked_at=original.CHECKED,
    )


async def test_full_original_rows_and_balance_body_survive_original_fold_clear(
    monkeypatch,
):
    sources, batches, _, _ = await original.population(monkeypatch)
    value = _consume(sources, batches)
    result = _finish(value, batches)
    raw, core = (
        json.loads(result.raw_source_json),
        json.loads(result.financial_facts.receipt_json),
    )
    assert raw["through_sequence"] == 3
    assert sha(result.raw_source_json) == result.raw_source_sha256
    assert len(raw["original_CURRENT_sections"]) == len(sources)
    for section, (chain, reference), batch in zip(
        raw["original_CURRENT_sections"], sources, batches, strict=True
    ):
        packet = lifecycle._packet(chain, reference)
        assert section["batch_sha256"] == batch.event_sha256
        for retained in section["pages"]:
            page = packet.observations[retained["request_index"]]
            assert bytes.fromhex(retained["response_body_hex"]) == page.response_body
            assert retained["original_rows"] == [
                row.canonical_json for row in page.rows
            ]
            assert retained["request_started_at"] == page.request_started_at.isoformat()
            assert (
                retained["headers_received_at"] == page.headers_received_at.isoformat()
            )
    assert raw["original_current_sources"] == core["original_current_sources"]
    assert (
        core["funding_accrual_events"]
        is core["loss_streak_seed"]
        is core["current_history_tail_finality"]
        is None
    )
    assert (
        result.account_complete
        is result.account_revision_issued
        is result.execution_authority
        is False
    )
    assert (
        value._fold is None
        and value._frozen_raw is None
        and value._current_sections == []
    )


async def test_financial_core_alone_cannot_replace_original_anchor_capture(monkeypatch):
    sources, batches, _, _ = await original.population(monkeypatch)
    value = bank.OriginalAccountRawProofBankAccumulatorV1(scope=original.SCOPE)
    for (chain, reference), batch in zip(sources, batches, strict=True):
        value._fold.consume_current(
            chain=chain,
            reference=reference,
            batch=batch,
            witnesses=original.batches_fixture.original_witnesses(sources, batch),
        )
    with pytest.raises(
        bank.OriginalRawProofBankError, match="current_anchor_population_missing"
    ):
        _finish(value, batches)
    assert value._fold is None


@pytest.mark.parametrize(
    "damage",
    ["omit_anchor", "modify_raw", "reorder_anchors", "wrong_head", "changed_policy"],
)
async def test_raw_source_omission_or_change_never_returns_partial_bank(
    monkeypatch, damage
):
    sources, batches, _, _ = await original.population(monkeypatch)
    value = _consume(sources, batches)
    head = None
    if damage == "omit_anchor":
        value._current_sections.pop()
    elif damage == "modify_raw":
        value._current_sections[0]["pages"][0]["response_body_hex"] = "00"
    elif damage == "reorder_anchors":
        value._current_sections[0], value._current_sections[1] = (
            value._current_sections[1],
            value._current_sections[0],
        )
    elif damage == "wrong_head":
        head = "f" * 64
    else:
        value._policy_sha256 = "f" * 64
    with pytest.raises(bank.OriginalRawProofBankError):
        _finish(value, batches, head=head)
    assert value._fold is None


async def test_byte_overflow_destroys_fold_without_truncating_rows(monkeypatch):
    sources, batches, _, _ = await original.population(monkeypatch)
    value = bank.OriginalAccountRawProofBankAccumulatorV1(scope=original.SCOPE)
    monkeypatch.setattr(bank, "MAX_RAW_BYTES", 1)
    with pytest.raises(bank.OriginalRawProofBankError):
        value.consume_current(
            chain=sources[0][0], reference=sources[0][1], batch=batches[0]
        )
    assert value._fold is None and value._current_sections == []


async def test_explicit_cancel_prevents_result_or_reuse(monkeypatch):
    sources, batches, _, _ = await original.population(monkeypatch)
    value = _consume(sources, batches)
    value.cancel()
    with pytest.raises(bank.OriginalRawProofBankError):
        _finish(value, batches)
    assert value._fold is None


async def test_closed_run_funding_v2_accepts_only_reconciled_explicit_zero():
    run = {
        "net_outcome_arithmetic_reconciled": True,
        "position_funding_total": {"numerator": "0", "denominator": "1"},
    }
    trade_bill = {"family": "bills", "raw": {"type": "2", "subType": "4"}}
    assert bank._closed_run_funding_obligations_v2([], []) == ()
    assert bank._closed_run_funding_obligations_v2([run], [trade_bill]) == ()
    assert bank._closed_run_funding_obligations_v2(
        [{**run, "position_funding_total": None}], [trade_bill]
    ) == ("closed_run_funding_total_unknown",)
    assert bank._closed_run_funding_obligations_v2(
        [{**run, "net_outcome_arithmetic_reconciled": False}], [trade_bill]
    ) == ("closed_run_funding_total_unknown",)
    assert bank._closed_run_funding_obligations_v2(
        [{**run, "position_funding_total": {"numerator": "1", "denominator": "1"}}],
        [trade_bill],
    ) == ("closed_run_funding_total_unattributed",)


@pytest.mark.parametrize(
    "rows",
    [
        [{"type": "8", "subType": "173", "balChg": "-1"}],
        [{"type": "8", "subType": "174", "balChg": "1"}],
        [
            {"type": "8", "subType": "173", "balChg": "-1"},
            {"type": "8", "subType": "174", "balChg": "1"},
        ],
        [{"type": "8", "subType": "other", "balChg": "-1"}],
        [{"type": "other", "subType": "173", "balChg": "-1"}],
    ],
)
async def test_closed_run_funding_v2_never_nets_or_ignores_unattributed_postings(rows):
    members = [
        {
            "family": "bills",
            "raw": row,
            "identity_sha256": f"{index + 1:064x}",
            "row_sha256": bank.sha(bank.canonical(row)),
            "locators": [{"original_index": index}],
        }
        for index, row in enumerate(rows)
    ]
    assert bank._closed_run_funding_obligations_v2([], members) == (
        "original_funding_posting_unattributed",
    )


_FUNDING_WINDOW_LEFT_V3 = datetime(2026, 11, 3, tzinfo=UTC)


def _funding_bill_v3(at, *, bill_id="901", amount="-1", subtype="173"):
    row = {
        "type": "8",
        "subType": subtype,
        "instType": "SWAP",
        "instId": "BTC-USDT-SWAP",
        "ccy": "USDT",
        "billId": bill_id,
        "ts": str(int(at.timestamp() * 1000)),
        "pnl": amount,
        "balChg": amount,
    }
    return {
        "family": "bills",
        "raw": row,
        "identity_sha256": bank.sha(bank.canonical(["bills", bill_id])),
        "row_sha256": bank.sha(bank.canonical(row)),
        "locators": [{"original_index": 0, "bill_id": bill_id}],
    }


def _closed_funded_run_v3(closed, *, updated=None, funding="-1"):
    updated = closed + timedelta(seconds=1) if updated is None else updated
    position = {
        "row_sha256": "a" * 64,
        "locator": {
            "archive_sha256": "b" * 64,
            "page_index": 0,
            "row_ordinal": 0,
            "page_sha256": "c" * 64,
        },
        "position_updated_at": updated.isoformat(),
    }
    return {
        "instrument_id": "BTC-USDT-SWAP",
        "opened_at_execution": (closed - timedelta(minutes=5)).isoformat(),
        "closed_at_execution": closed.isoformat(),
        "lifecycle_source_sha256": "d" * 64,
        "original_fill_rows": [{"identity_sha256": "e" * 64, "row_sha256": "f" * 64}],
        "position_history_row": position,
        "position_funding_total": {"numerator": funding, "denominator": "1"},
        "reconciled_closed_run_net_pnl": {"numerator": "-1", "denominator": "1"},
        "net_outcome_arithmetic_reconciled": True,
    }


async def test_funding_window_v3_excludes_only_before_each_unchanged_left_edge():
    left = _FUNDING_WINDOW_LEFT_V3
    bill = _funding_bill_v3(left - timedelta(minutes=2))
    run = _closed_funded_run_v3(left - timedelta(minutes=3))
    daily = bank._closed_run_funding_window_v3([run], [bill], started_at=left)
    weekly = bank._closed_run_funding_window_v3(
        [run], [bill], started_at=left - timedelta(days=7)
    )
    assert daily["missing_obligations"] == []
    assert daily["excluded_bill_count"] == daily["excluded_closed_run_count"] == 1
    assert re.fullmatch(r"[0-9a-f]{64}", daily["excluded_bill_population_sha256"])
    assert re.fullmatch(r"[0-9a-f]{64}", daily["excluded_closed_run_population_sha256"])
    assert weekly["excluded_bill_count"] == weekly["excluded_closed_run_count"] == 0
    assert "original_funding_posting_unattributed" in weekly["missing_obligations"]
    assert "closed_run_funding_total_unattributed" in weekly["missing_obligations"]
    # The previously frozen global V2 meaning remains unchanged.
    assert bank._closed_run_funding_obligations_v2([run], [bill]) == (
        "closed_run_funding_total_unattributed",
        "original_funding_posting_unattributed",
    )


async def test_funding_window_v3_retains_opposite_sign_bill_identities_separately():
    left = _FUNDING_WINDOW_LEFT_V3
    first = _funding_bill_v3(left - timedelta(minutes=4), bill_id="901")
    second = _funding_bill_v3(
        left - timedelta(minutes=3), bill_id="902", amount="1", subtype="174"
    )
    run = _closed_funded_run_v3(left - timedelta(minutes=5))
    one = bank._closed_run_funding_window_v3([run], [first], started_at=left)
    both = bank._closed_run_funding_window_v3([run], [first, second], started_at=left)
    assert both["missing_obligations"] == []
    assert both["excluded_bill_count"] == 2
    assert both["excluded_closed_run_count"] == 1
    assert (
        both["excluded_bill_population_sha256"]
        != one["excluded_bill_population_sha256"]
    )
    assert bank._closed_run_funding_obligations_v2([run], [first, second]) == (
        "closed_run_funding_total_unattributed",
        "original_funding_posting_unattributed",
    )


@pytest.mark.parametrize("offset_seconds", [0, 1])
async def test_funding_window_v3_does_not_exclude_bill_at_or_after_left_edge(
    offset_seconds,
):
    left = _FUNDING_WINDOW_LEFT_V3
    bill = _funding_bill_v3(left + timedelta(seconds=offset_seconds))
    run = _closed_funded_run_v3(left - timedelta(minutes=3))
    result = bank._closed_run_funding_window_v3([run], [bill], started_at=left)
    assert result["excluded_bill_count"] == 0
    assert "original_funding_posting_unattributed" in result["missing_obligations"]


@pytest.mark.parametrize("close_offset_seconds", [60, 59])
async def test_funding_window_v3_requires_strict_matured_close_and_update(
    close_offset_seconds,
):
    left = _FUNDING_WINDOW_LEFT_V3
    run = _closed_funded_run_v3(left - timedelta(seconds=close_offset_seconds))
    result = bank._closed_run_funding_window_v3([run], [], started_at=left)
    assert result["excluded_closed_run_count"] == 0
    assert "closed_run_funding_total_unattributed" in result["missing_obligations"]


async def test_funding_window_v3_requires_position_update_matured_as_well():
    left = _FUNDING_WINDOW_LEFT_V3
    run = _closed_funded_run_v3(
        left - timedelta(minutes=3), updated=left - timedelta(seconds=60)
    )
    result = bank._closed_run_funding_window_v3([run], [], started_at=left)
    assert result["excluded_closed_run_count"] == 0
    assert "closed_run_funding_total_unattributed" in result["missing_obligations"]


async def test_funding_window_v3_never_excludes_malformed_or_unreconciled_sources():
    left = _FUNDING_WINDOW_LEFT_V3
    old = left - timedelta(minutes=5)
    bill = _funding_bill_v3(old)
    altered = {**bill, "row_sha256": "0" * 64}
    with pytest.raises(bank.OriginalRawProofBankError):
        bank._closed_run_funding_window_v3([], [altered], started_at=left)
    bad_raw = {**bill["raw"], "type": "other"}
    mismatched = {
        **bill,
        "raw": bad_raw,
        "row_sha256": bank.sha(bank.canonical(bad_raw)),
    }
    contradictory = bank._closed_run_funding_window_v3(
        [], [mismatched], started_at=left
    )
    assert contradictory["excluded_bill_count"] == 0
    assert (
        "original_funding_posting_unattributed" in contradictory["missing_obligations"]
    )
    run = _closed_funded_run_v3(old)
    unreconciled = {**run, "net_outcome_arithmetic_reconciled": False}
    result = bank._closed_run_funding_window_v3([unreconciled], [], started_at=left)
    assert result["excluded_closed_run_count"] == 0
    assert "closed_run_funding_total_unknown" in result["missing_obligations"]


async def test_funding_window_v3_rejects_fee_mixed_invalid_time_and_duplicate_id():
    left = _FUNDING_WINDOW_LEFT_V3
    old = left - timedelta(minutes=5)
    bill = _funding_bill_v3(old)
    for change in ({"fee": "-0.01", "balChg": "-1.01"}, {"ts": "unknown"}):
        changed_raw = {**bill["raw"], **change}
        changed = {
            **bill,
            "raw": changed_raw,
            "row_sha256": bank.sha(bank.canonical(changed_raw)),
        }
        result = bank._closed_run_funding_window_v3([], [changed], started_at=left)
        assert result["excluded_bill_count"] == 0
        assert "original_funding_posting_unattributed" in result["missing_obligations"]
    duplicate = _funding_bill_v3(old - timedelta(seconds=1), bill_id="901")
    with pytest.raises(bank.OriginalRawProofBankError):
        bank._closed_run_funding_window_v3([], [bill, duplicate], started_at=left)
