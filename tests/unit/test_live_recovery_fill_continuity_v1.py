"""Declared Live recovery fill DATA with no network, lease, or write authority."""

from dataclasses import replace
from itertools import pairwise

import pytest

from app.domain.source_primitives import canonical, sha
from app.exchange.okx.live_account_config_observation_v1 import _header_digest
from app.exchange.okx.live_account_history_page_v1 import (
    LiveAccountHistoryPageV1,
    live_account_history_page_receipt_document_v1,
    select_live_account_history_page_v1,
)
from app.okx_live import recovery_fill_continuity_v1 as subject
from tests import native_live_postsubmit_fixtures_v1 as raw

_BASE = raw.BASE // 1_000_000
_BEGIN = _BASE + 10
_CUTOFF = raw.stamp(100)
_END = _BASE + 99
_BARRIER = raw.stamp(0)


def _fill(bill_id, trade_id, order_id, offset, **changes):
    time = _BASE + offset
    return {
        "billId": bill_id,
        "tradeId": trade_id,
        "ordId": order_id,
        "instType": "SWAP",
        "instId": raw.INSTRUMENT,
        "side": "buy" if order_id == "123" else "sell",
        "fillPx": "100.1",
        "fillSz": "1",
        "fillTime": str(time),
        "ts": str(time + 1),
        "fee": "-0.01",
        "feeCcy": "USDT",
        **changes,
    }


@pytest.fixture
def rows():
    return (
        _fill("801", "301", "123", 25),
        _fill("802", "302", "124", 69),
        _fill("803", "301", "999", 77, instId="BTC-USD-SWAP"),
    )


def _page(rows, at, *, begin=_BEGIN, end=_END, after=None):
    selector = select_live_account_history_page_v1(
        "fills_history",
        begin_ms=str(begin),
        end_ms=str(end),
        inst_type="SWAP",
        after=after,
    )
    common = raw._common(rows, at)
    common["headers_sha256"] = _header_digest(common["raw_headers"])
    page = LiveAccountHistoryPageV1(
        selector=selector,
        row_ids=tuple(row["billId"] for row in rows),
        row_count=len(rows),
        empty_page=not rows,
        **common,
    )
    return replace(
        page,
        receipt_sha256=sha(
            canonical(live_account_history_page_receipt_document_v1(page))
        ),
    )


def _partition(rows, *, start=200, **bounds):
    descending = tuple(rows)
    if not descending:
        return (_page((), start, **bounds),)
    return (
        _page(descending, start, **bounds),
        _page((), start + 510, after=descending[-1]["billId"], **bounds),
    )


def _verify(pages, *, entry, exit=(), **changes):
    context = {
        "instrument_id": raw.INSTRUMENT,
        "begin_ms": str(_BEGIN),
        "barrier": _BARRIER,
        "cutoff": _CUTOFF,
        "validated_at": raw.stamp(2000),
        "origin": raw.ORIGIN,
        "binding": raw.BINDING,
        **changes,
    }
    return subject.verify_live_recovery_fill_continuity_v1(
        pages, entry_fills=entry, exit_fills=exit, **context
    )


def test_same_instrument_window_matches_exact_entry_and_exit(rows):
    entry, exit, foreign_instrument = rows
    pages = _partition((foreign_instrument, exit, entry))
    result = _verify(pages, entry=(entry,), exit=(exit,))
    assert result == _verify(pages, entry=(entry,), exit=(exit,))
    assert (
        result.history_page_count,
        result.history_partition_count,
        result.source_row_count,
        result.entry_fill_count,
        result.exit_fill_count,
    ) == (2, 1, 3, 1, 1)
    assert len(result.continuity_sha256) == 64
    assert (
        result.execution_authority
        is result.resolution_authority
        is result.source_authenticity_verified
        is False
    )


def test_open_hold_and_zero_fill_use_only_their_accepted_facts(rows):
    entry, _, foreign_instrument = rows
    open_hold = _verify(_partition((foreign_instrument, entry)), entry=(entry,))
    assert open_hold.entry_fill_count == 1 and open_hold.exit_fill_count == 0
    zero_fill = _verify(_partition((foreign_instrument,)), entry=())
    assert zero_fill.entry_fill_count == zero_fill.exit_fill_count == 0
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(_partition((entry,)), entry=())


def test_complete_adjacent_partitions_conserve_history_and_cursor(rows):
    entry, exit, foreign_instrument = rows
    split = _BASE + 50
    pages = (
        *_partition((entry,), end=split),
        *_partition((foreign_instrument, exit), start=850, begin=split + 1),
    )
    result = _verify(pages, entry=(entry,), exit=(exit,))
    assert result.history_partition_count == 2
    assert result.history_page_count == 4 and result.source_row_count == 3


@pytest.mark.parametrize("gap", (-1, 1))
def test_overlap_or_gap_between_partitions_is_incomplete(rows, gap):
    entry, exit, _ = rows
    split = _BASE + 50
    pages = (
        *_partition((entry,), end=split),
        *_partition((exit,), start=850, begin=split + 1 + gap),
    )
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(pages, entry=(entry,), exit=(exit,))


def test_long_window_plan_closes_each_boundary_at_previous_millisecond():
    begin = _END - 79 * 86_400_000
    planned = subject.live_recovery_fill_history_partitions_v1(
        str(begin), cutoff=_CUTOFF
    )
    assert len(planned) == 3
    assert planned[0].begin_ms == str(begin)
    assert planned[-1].end_ms == str(_END)
    assert all(
        int(left.end_ms) + 1 == int(right.begin_ms) for left, right in pairwise(planned)
    )


@pytest.mark.parametrize(
    "changes",
    (
        {"ordId": "125"},
        {"fee": "-0.02"},
        {"instId": ""},
        {"fillTime": str(_BASE + 72)},
        {"ts": str(_END + 1)},
        {"fillTime": str(_BEGIN - 1)},
    ),
)
def test_same_instrument_replay_rejects_conflicts_and_invalid_source_time(
    rows, changes
):
    entry, exit, _ = rows
    pages = _partition(({**exit, **changes}, entry))
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(pages, entry=(entry,), exit=(exit,))


def test_duplicate_trade_and_foreign_same_instrument_fill_are_refused(rows):
    entry, exit, _ = rows
    duplicate_trade = {**exit, "tradeId": entry["tradeId"]}
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(
            _partition((duplicate_trade, entry)),
            entry=(entry,),
            exit=(duplicate_trade,),
        )
    foreign = _fill("803", "303", "125", 75)
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(_partition((foreign, exit, entry)), entry=(entry,), exit=(exit,))


def test_replayed_partition_bill_identity_cannot_follow_a_fresh_window(rows):
    entry, exit, _ = rows
    split = _BASE + 50
    pages = (
        *_partition((entry,), end=split),
        *_partition(({**exit, "billId": entry["billId"]},), start=850, begin=split + 1),
    )
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(pages, entry=(entry,), exit=(exit,))


def test_terminal_and_exact_bill_cursor_are_required_even_on_short_page(rows):
    entry, _, _ = rows
    pages = _partition((entry,))
    for invalid in (
        pages[:-1],
        (pages[0], _page((), 710, after=entry["tradeId"])),
        (*pages, _page((), 1250, after=entry["billId"])),
    ):
        with pytest.raises(subject.LiveRecoveryFillContinuityError):
            _verify(invalid, entry=(entry,))


def test_source_receipts_and_fresh_lease_context_cannot_be_substituted(rows):
    entry, _, _ = rows
    pages = _partition((entry,))
    altered = (replace(pages[0], raw_body=b"{}"), pages[1])
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(altered, entry=(entry,))
    for change in (
        {"binding": "8" * 64},
        {"origin": "https://eea.okx.com"},
        {"validated_at": raw.stamp(600)},
        {"cutoff": raw.stamp(201)},
    ):
        with pytest.raises(subject.LiveRecoveryFillContinuityError):
            _verify(pages, entry=(entry,), **change)


def test_exit_must_be_distinct_and_causally_after_entry(rows):
    entry, exit, _ = rows
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(_partition((exit, entry)), entry=(exit,), exit=(entry,))
    same_order = {**exit, "ordId": entry["ordId"]}
    with pytest.raises(subject.LiveRecoveryFillContinuityError):
        _verify(_partition((same_order, entry)), entry=(entry,), exit=(same_order,))
