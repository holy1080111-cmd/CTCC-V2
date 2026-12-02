"""Pure replay of same-instrument Live recovery fill continuity."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from itertools import groupby

from app.domain.source_primitives import (
    ClockStamp,
    canonical,
    decode,
    sha,
    validate_stamps,
)
from app.exchange.okx import live_account_history_chain_v1 as history
from app.exchange.okx.live_account_history_page_v1 import (
    _MAX_WINDOW_MS,
    LiveAccountHistoryPageV1,
    LiveAccountHistorySelectorV1,
    _check_pure_page,
    select_live_account_history_page_v1,
)

_MAX_PARTITIONS = 3
_FILL_HISTORY = "fills_history"
_NS_PER_MS = 1_000_000
_ID = re.compile(r"[1-9][0-9]{0,39}")
_MS = re.compile(r"[1-9][0-9]{12}")
_SWAP = re.compile(r"[A-Z0-9_]{1,32}-[A-Z0-9_]{1,20}-SWAP")
_USDT_SWAP = re.compile(r"[A-Z0-9]{1,20}-USDT-SWAP")


class LiveRecoveryFillContinuityError(ValueError):
    """The Live fill window cannot support a continuity claim."""


@dataclass(frozen=True, slots=True)
class LiveRecoveryFillContinuityV1:
    continuity_sha256: str
    history_page_count: int
    history_partition_count: int
    source_row_count: int
    entry_fill_count: int
    exit_fill_count: int
    execution_authority: bool = field(default=False, init=False)
    resolution_authority: bool = field(default=False, init=False)
    source_authenticity_verified: bool = field(default=False, init=False)


def _need(condition):
    if condition is not True:
        raise LiveRecoveryFillContinuityError(
            "live_recovery_fill_continuity_incomplete"
        )


def _bounds(begin_ms, cutoff):
    _need(type(begin_ms) is str and _MS.fullmatch(begin_ms) is not None)
    _need(type(cutoff) is ClockStamp)
    begin = int(begin_ms)
    end = cutoff.utc_ns // _NS_PER_MS - 1
    retention = history._MAX_AGE_DAYS[_FILL_HISTORY] * history._DAY_MS
    _need(0 <= end - begin < retention)
    return begin, end


def _selector(begin, end, *, after=None):
    return select_live_account_history_page_v1(
        _FILL_HISTORY,
        begin_ms=str(begin),
        end_ms=str(end),
        inst_type="SWAP",
        after=after,
    )


def live_recovery_fill_history_partitions_v1(begin_ms, *, cutoff):
    """Plan gap-free closed windows ending at the last complete millisecond."""
    begin, end = _bounds(begin_ms, cutoff)
    span = _MAX_WINDOW_MS + 1
    return tuple(
        _selector(start, min(end, start + span - 1))
        for start in range(begin, end + 1, span)
    )


def _partition_bounds(page):
    selector = page.selector
    return selector.begin_ms, selector.end_ms


def _verified_partition(pages, begin, end, validated_at):
    initial, after = pages[0].stamps[0], None
    _need(1 <= len(pages) <= history._PAGE_CAP)
    rows = []
    for index, page in enumerate(pages):
        _need(page.selector == _selector(begin, end, after=after))
        _need(page.empty_page is (index == len(pages) - 1))
        if index:
            _need(
                page.stamps[0].monotonic_ns - pages[index - 1].stamps[-1].monotonic_ns
                >= 500_000_000
            )
        history._require_window(page.selector, start=initial, through=validated_at)
        history._check_row_times(page)
        rows.extend(decode(page.raw_body)["data"])
        if not page.empty_page:
            after = page.row_ids[-1]
    return rows


def _window_rows(pages, *, begin, end, barrier, cutoff, validated_at, origin, binding):
    _need(
        type(pages) is tuple and 1 <= len(pages) <= _MAX_PARTITIONS * history._PAGE_CAP
    )
    _need(type(origin) is type(binding) is str)
    _need(type(barrier) is type(validated_at) is ClockStamp)
    previous = cutoff
    for page in pages:
        _need(
            type(page) is LiveAccountHistoryPageV1
            and type(page.selector) is LiveAccountHistorySelectorV1
            and page.origin == origin
            and page.lease_binding_id == binding
            and page.synthetic_mock is pages[0].synthetic_mock
        )
        _check_pure_page(page)
        _need(
            page.stamps[0].utc_ns > previous.utc_ns
            and page.stamps[0].monotonic_ns > previous.monotonic_ns
        )
        previous = page.stamps[-1]
    validate_stamps(
        tuple(
            stamp.model_dump()
            for stamp in (
                barrier,
                cutoff,
                *(stamp for page in pages for stamp in page.stamps),
                validated_at,
            )
        )
    )

    result, source_bill_ids = [], set()
    next_begin = begin
    partition_count = 0
    for (first, last), grouped in groupby(pages, key=_partition_bounds):
        partition_count += 1
        _need(partition_count <= _MAX_PARTITIONS and first == str(next_begin))
        _need(type(last) is str and _MS.fullmatch(last) is not None)
        last_ms = int(last)
        _need(next_begin <= last_ms <= end)
        partition = _verified_partition(
            tuple(grouped), next_begin, last_ms, validated_at
        )
        for row in partition:
            bill_id = row["billId"]
            _need(bill_id not in source_bill_ids)
            source_bill_ids.add(bill_id)
        result.extend(partition)
        next_begin = last_ms + 1
    _need(next_begin == end + 1)
    return result, partition_count


def _fill_id(row, name):
    value = row.get(name)
    _need(type(value) is str and _ID.fullmatch(value) is not None)
    return value


def _fill_time(row, name):
    value = row.get(name)
    _need(type(value) is str and _MS.fullmatch(value) is not None)
    return int(value)


def _exact_fill_rows(rows, *, instrument_id, begin, end):
    result, trades = {}, set()
    for row in rows:
        _need(
            type(row) is dict
            and row.get("instId") == instrument_id
            and row.get("instType") == "SWAP"
        )
        bill_id, trade_id = _fill_id(row, "billId"), _fill_id(row, "tradeId")
        _fill_id(row, "ordId")
        _need(bill_id not in result and trade_id not in trades)
        _need(begin <= _fill_time(row, "fillTime") <= _fill_time(row, "ts") <= end)
        result[bill_id] = canonical(row)
        trades.add(trade_id)
    return result


def _fill_scope(source_rows, *, instrument_id):
    matched = []
    for row in source_rows:
        source_instrument = row.get("instId")
        _need(
            type(source_instrument) is str
            and _SWAP.fullmatch(source_instrument) is not None
        )
        if source_instrument == instrument_id:
            matched.append(row)
    return matched


def _require_order_chronology(entry_fills, exit_fills):
    entry_orders = {row["ordId"] for row in entry_fills}
    exit_orders = {row["ordId"] for row in exit_fills}
    _need(len(entry_orders) <= 1 and len(exit_orders) <= 1)
    if exit_fills:
        _need(
            bool(entry_fills)
            and entry_orders.isdisjoint(exit_orders)
            and max(_fill_time(row, "fillTime") for row in entry_fills)
            <= min(_fill_time(row, "fillTime") for row in exit_fills)
        )


def verify_live_recovery_fill_continuity_v1(
    history_pages,
    *,
    instrument_id,
    begin_ms,
    barrier,
    cutoff,
    validated_at,
    origin,
    binding,
    entry_fills,
    exit_fills=(),
):
    """Compare a bounded history chain to accepted exact order fills.

    Data constructors do not authenticate an exchange peer. The recovery owner
    must separately verify the pinned fresh lease, account, and raw custody.
    """
    try:
        begin, end = _bounds(begin_ms, cutoff)
        _need(
            type(instrument_id) is str
            and _USDT_SWAP.fullmatch(instrument_id) is not None
        )
        _need(type(entry_fills) is type(exit_fills) is tuple)
        rows, partitions = _window_rows(
            history_pages,
            begin=begin,
            end=end,
            barrier=barrier,
            cutoff=cutoff,
            validated_at=validated_at,
            origin=origin,
            binding=binding,
        )
        _need(len(entry_fills) + len(exit_fills) <= len(rows))
        scope = {"instrument_id": instrument_id, "begin": begin, "end": end}
        expected = _exact_fill_rows((*entry_fills, *exit_fills), **scope)
        _require_order_chronology(entry_fills, exit_fills)
        observed = _exact_fill_rows(
            _fill_scope(rows, instrument_id=instrument_id), **scope
        )
        _need(observed == expected)
        digest = sha(
            canonical(
                {
                    "schema_version": "ctcc.live_recovery_fill_continuity.v1",
                    "instrument_id": instrument_id,
                    "begin_ms": begin_ms,
                    "end_ms": str(end),
                    "history_pages": [page.receipt_sha256 for page in history_pages],
                    "entry_fills_sha256": sha(canonical(list(entry_fills))),
                    "exit_fills_sha256": sha(canonical(list(exit_fills))),
                }
            )
        )
        return LiveRecoveryFillContinuityV1(
            digest,
            len(history_pages),
            partitions,
            len(rows),
            len(entry_fills),
            len(exit_fills),
        )
    except LiveRecoveryFillContinuityError:
        raise
    except Exception:  # noqa: BLE001 -- never expose raw source/identity.
        raise LiveRecoveryFillContinuityError(
            "live_recovery_fill_continuity_incomplete"
        ) from None
