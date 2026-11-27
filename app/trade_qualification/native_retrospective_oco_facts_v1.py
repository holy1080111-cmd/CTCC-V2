"""Retrospective original Demo OCO terminal DATA from one raw read batch."""

from calendar import monthrange
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from fractions import Fraction
from itertools import groupby
from re import compile as compile_pattern

from app.domain.source_primitives import canonical, decode, sha
from app.trade_qualification import control_bound_ledger as bound
from app.trade_qualification import native_close_contracts_v1 as chronology
from app.trade_qualification import native_protective_exit_facts_v1 as protective
from app.trade_qualification import native_reconciliation_facts_v1 as facts

VERSION = "ctcc.native_retrospective_original_oco_exit_data.v1"
CLASSIFICATION = "retrospective_original_oco_full_exit_flat"
_ALGO = "/api/v5/trade/order-algo"
_ORDER = "/api/v5/trade/order"
_CONFIG = "/api/v5/account/config"
_SHA256 = compile_pattern(r"[0-9a-f]{64}\Z")
_FILL_SOURCES = (
    ("recent", "/api/v5/trade/fills"),
    ("history", "/api/v5/trade/fills-history"),
)
_BILL_SOURCES = (
    ("recent", "/api/v5/account/bills"),
    ("archive", "/api/v5/account/bills-archive"),
)
_FLAT_LISTS = (
    ("pending_orders", "/api/v5/trade/orders-pending", {}, "ordId"),
    *(
        (
            "algo_" + kind,
            "/api/v5/trade/orders-algo-pending",
            {"ordType": kind},
            "algoId",
        )
        for kind in facts.read.ALGO_TYPES
    ),
)
_ROLES = (
    "config_before",
    "order_before",
    "fills_recent",
    "fills_history",
    "balance",
    "positions",
    "account_risk",
    *(role for role, _, _, _ in _FLAT_LISTS),
    "leverage",
    "order_after",
    "config_after",
    "retrospective_parent_by_id",
    "retrospective_algo_by_client",
    "exit_order_before",
    *("exit_fills_" + suffix for suffix, _ in _FILL_SOURCES),
    *("exit_all_fills_" + suffix for suffix, _ in _FILL_SOURCES),
    *("exit_bills_" + suffix for suffix, _ in _BILL_SOURCES),
    "exit_order_after",
    "protection_after",
    "retrospective_config_after",
)


@dataclass(frozen=True, slots=True, repr=False)
class NativeRetrospectiveOCOExitAssessmentV1:
    receipt_json: bytes = field(repr=False)
    execution_authority: bool = field(default=False, init=False)
    order_retry_authority: bool = field(default=False, init=False)
    release_authority: bool = field(default=False, init=False)


def _need(value):
    facts.need(value, "native_retrospective_original_oco_incomplete_or_changed")


def _read_set(target, observations):
    _need(
        type(observations) is tuple
        and 1 <= len(observations) <= facts.read.MAX_REQUESTS
        and all(
            type(item) is tuple
            and len(item) == 2
            and type(item[0]) is str
            and type(item[1]) is facts.read.DemoReconciliationObservationV1
            for item in observations
        )
    )
    groups = groupby(role for role, _ in observations)
    _need(tuple(role for role, _ in groups) == _ROLES)
    first, last = observations[0][1], observations[-1][1]
    _need(
        all(
            type(page.read_session_id) is str
            and _SHA256.fullmatch(page.read_session_id) is not None
            and page.read_session_id == first.read_session_id
            and type(page.request_signature_sha256) is str
            and _SHA256.fullmatch(page.request_signature_sha256) is not None
            and type(page.certificate_sha256) is str
            and _SHA256.fullmatch(page.certificate_sha256) is not None
            and type(page.path) is str
            and type(page.request_url) is str
            and type(page.parameters) is tuple
            and all(
                type(value) is tuple
                and len(value) == 2
                and all(type(item) is str for item in value)
                for value in page.parameters
            )
            and type(page.raw_body) is bytes
            and type(page.started_at) is datetime
            and type(page.headers_at) is datetime
            and type(page.eof_at) is datetime
            and all(
                stamp.tzinfo is UTC
                for stamp in (page.started_at, page.headers_at, page.eof_at)
            )
            and all(
                type(stamp) is int and stamp > 0
                for stamp in (
                    page.started_monotonic_ns,
                    page.headers_monotonic_ns,
                    page.eof_monotonic_ns,
                )
            )
            for _, page in observations
        )
        and sum(len(page.raw_body) for _, page in observations)
        <= facts.read.MAX_BATCH_BYTES
    )
    chronology._chronology(target, observations)
    _need(
        last.eof_at - first.started_at <= timedelta(seconds=60)
        and last.eof_monotonic_ns - first.started_monotonic_ns <= 60_000_000_000
    )
    for role, page in observations:
        if role.endswith("fills_recent"):
            role = "fills_recent"
        elif role.endswith("fills_history"):
            role = "fills_history"
        elif role in (
            "retrospective_parent_by_id",
            "exit_order_before",
            "exit_order_after",
        ):
            role = "order_before"
        elif role.startswith("exit_bills_"):
            for row in facts.rows(page):
                facts.source_time(row.get("ts"), page)
        facts._source_clocks(((role, page),))
    return first.started_at


def _marked_intent(target):
    _need(type(target) is facts.NativeReconciliationTargetV1)
    request = facts.wire.checked_request(target.request)
    _need(
        request.scope.environment == "demo"
        and request.scope.settlement_currency == "USDT"
        and facts.wire.canonical_request(request) == target.request_json
        and target.original_credential_session_sha256
        == request.credential_session_sha256
        and type(target.durable_lineage_sha256) is str
        and _SHA256.fullmatch(target.durable_lineage_sha256) is not None
    )
    replayed, consumed = bound.replay_control_bound_intent(
        target.intent_json, request, expected_sha256=target.intent_sha256
    )
    purpose = replayed.normal_protected_entry_purpose
    _need(
        type(purpose) is bound.NormalProtectedEntryPurposeV1
        and purpose.action == "entry_hold"
        and purpose.reservation_id == consumed.reservation_id == target.reservation_id
    )
    inner = decode(
        decode(replayed.canonical_json.encode())["intent_json"].encode(),
        facts.wire.MAX_NATIVE_BYTES,
    )
    return request, consumed, purpose, inner


def _parent(observations, expected, consumed):
    by_client = {"instId": expected["instId"], "clOrdId": expected["clOrdId"]}
    entry = protective._one(observations, "order_before", _ORDER, by_client)
    _need(entry == protective._one(observations, "order_after", _ORDER, by_client))
    accumulated, created, updated = facts._order(entry, expected)
    size = facts.number(expected["sz"], positive=True)
    _need(
        entry["state"] == "filled"
        and accumulated == size
        and chronology._milliseconds(consumed.updated_at)
        <= int(created)
        < chronology._milliseconds(consumed.deadline)
        and entry
        == protective._one(
            observations,
            "retrospective_parent_by_id",
            _ORDER,
            {"instId": expected["instId"], "ordId": entry["ordId"]},
        )
    )
    original = expected["attachAlgoOrds"][0]
    actual = entry.get("attachAlgoOrds")
    _need(type(actual) is list and len(actual) == 1 and type(actual[0]) is dict)
    part = actual[0]
    _need(
        all(
            part.get(key) == original[key]
            for key in (
                "attachAlgoClOrdId",
                "slOrdPx",
                "tpOrdPx",
                "slTriggerPxType",
                "tpTriggerPxType",
            )
        )
        and all(
            facts.number(part.get(key), positive=True)
            == facts.number(original[key], positive=True)
            for key in ("slTriggerPx", "tpTriggerPx")
        )
        and part.get("failCode") in {None, "", "0"}
        and (
            entry.get("attachAlgoClOrdId") in (None, "", original["attachAlgoClOrdId"])
        )
    )
    return entry, size, int(created), int(updated)


def _terminal_algo(observations, expected, protection_id, size, leverage):
    by_client = facts._single_page(observations, "retrospective_algo_by_client")
    _need(
        by_client.path == _ALGO
        and by_client.parameters == (("algoClOrdId", protection_id),)
    )
    rows = facts.rows(by_client)
    _need(len(rows) == 1)
    algo = rows[0]
    algo_id = algo.get("algoId")
    _need(type(algo_id) is str and facts._ID.fullmatch(algo_id) is not None)
    _need(
        algo
        == protective._one(observations, "protection_after", _ALGO, {"algoId": algo_id})
    )
    bracket = expected["attachAlgoOrds"][0]
    opposite = "sell" if expected["side"] == "buy" else "buy"
    children = algo.get("ordIdList")
    _need(
        all(
            algo.get(key) == value
            for key, value in {
                "algoClOrdId": protection_id,
                "instId": expected["instId"],
                "instType": "SWAP",
                "tdMode": "isolated",
                "posSide": expected["posSide"],
                "side": opposite,
                "ordType": "oco",
                "state": "effective",
                "slOrdPx": bracket["slOrdPx"],
                "tpOrdPx": bracket["tpOrdPx"],
                "slTriggerPxType": "mark",
                "tpTriggerPxType": "mark",
            }.items()
        )
        and algo.get("actualSide") in {"tp", "sl"}
        and algo.get("failCode") in {"", "0"}
        and algo.get("subAlgoIdList") == []
        and facts.number(algo.get("sz"), positive=True) == size
        and facts.number(algo.get("actualSz"), positive=True) == size
        and facts.number(algo.get("lever"), positive=True) == leverage
        and all(
            facts.number(algo.get(key), positive=True)
            == facts.number(bracket[key], positive=True)
            for key in ("slTriggerPx", "tpTriggerPx")
        )
        and (expected["posSide"] != "net" or algo.get("reduceOnly") == "true")
        and type(children) is list
        and len(children) == 1
        and type(children[0]) is str
        and facts._ID.fullmatch(children[0]) is not None
        and algo.get("ordId") in (None, "", children[0])
    )
    created = facts.source_time(algo.get("cTime"), by_client)
    triggered = facts.source_time(algo.get("triggerTime"), by_client)
    updated = facts.source_time(algo.get("uTime"), by_client)
    _need(created <= triggered <= updated)
    actual_px = algo.get("actualPx")
    if actual_px not in (None, ""):
        facts.number(actual_px)
    return algo, children[0], opposite


def _child(observations, expected, algo, child_id, opposite, size, leverage):
    query = {"instId": expected["instId"], "ordId": child_id}
    child = protective._one(observations, "exit_order_before", _ORDER, query)
    _need(
        child == protective._one(observations, "exit_order_after", _ORDER, query)
        and all(
            child.get(key) == value
            for key, value in {
                "ordId": child_id,
                "algoId": algo["algoId"],
                "algoClOrdId": algo["algoClOrdId"],
                "instId": expected["instId"],
                "instType": "SWAP",
                "tdMode": "isolated",
                "posSide": expected["posSide"],
                "side": opposite,
                "ordType": "market",
                "state": "filled",
            }.items()
        )
        and facts.number(child.get("sz"), positive=True) == size
        and facts.number(child.get("accFillSz"), positive=True) == size
        and facts.number(child.get("lever"), positive=True) == leverage
        and (expected["posSide"] != "net" or child.get("reduceOnly") == "true")
    )
    return child


def _archive_start(cutoff):
    # Admit only the intersection of the calendar-month and 90-day readings
    # of OKX's documented three-month archive range.
    year, month_zero = divmod(cutoff.year * 12 + cutoff.month - 1 - 3, 12)
    month = month_zero + 1
    calendar_floor = cutoff.replace(
        year=year, month=month, day=min(cutoff.day, monthrange(year, month)[1])
    )
    return chronology._milliseconds(max(calendar_floor, cutoff - timedelta(days=90)))


def _account_evidence(observations, request, expected, config, exit_time):
    _need(not facts._balance_and_risk(observations, request))
    balance = protective._one(observations, "balance", "/api/v5/account/balance", {})
    risk = protective._one(
        observations, "account_risk", "/api/v5/account/account-position-risk", {}
    )
    _need(
        exit_time <= int(balance["uTime"]) <= int(risk["ts"])
        and all(
            not facts.chain(observations, role, path, query, cursor)
            for role, path, query, cursor in _FLAT_LISTS
        )
        and config
        == protective._one(observations, "retrospective_config_after", _CONFIG, {})
    )
    leverage = [
        row
        for row in facts.one(
            observations,
            "leverage",
            "/api/v5/account/leverage-info",
            {"instId": expected["instId"], "mgnMode": "isolated"},
        )
        if row.get("instId") == expected["instId"]
        and row.get("mgnMode") == "isolated"
        and row.get("posSide") == expected["posSide"]
    ]
    _need(
        len(leverage) == 1
        and facts.number(leverage[0].get("lever"), positive=True)
        == request.risk_inputs.requested_leverage
    )
    return risk["ts"]


def _account_activity(
    observations, expected, entries, exits, created, exit_time, cutoff
):
    end = chronology._milliseconds(cutoff)
    _need(_archive_start(cutoff) < created <= exit_time < end)
    bounds = {"begin": str(created), "end": str(end)}
    population = {}
    for suffix, path in _FILL_SOURCES:
        for row in facts.chain(
            observations,
            "exit_all_fills_" + suffix,
            path,
            {"instType": "SWAP", **bounds},
            "billId",
        ):
            trade = row.get("tradeId")
            _need(type(trade) is str and created <= int(row["ts"]) <= end)
            previous = population.setdefault(trade, row)
            _need(previous == row)
    _need(population == {**entries, **exits})
    order_ids = {row["ordId"] for row in population.values()}
    bills = {}
    for suffix, path in _BILL_SOURCES:
        for row in facts.chain(
            observations, "exit_bills_" + suffix, path, bounds, "billId"
        ):
            _need(
                row.get("instId") == expected["instId"]
                and row.get("ccy") == "USDT"
                and row.get("type") in {"2", "8"}
            )
            bill_time = int(row["ts"])
            _need(created <= bill_time <= end)
            _need(
                row.get("ordId") in order_ids
                if row["type"] == "2"
                else bill_time <= exit_time
            )
            facts.number(row.get("balChg"))
            previous = bills.setdefault(row["billId"], row)
            _need(previous == row)
    return sum(
        (facts.number(row["balChg"]) for row in bills.values() if row["type"] == "8"),
        Fraction(0),
    )


def assess_retrospective_original_oco_exit_v1(target, observations):
    """Prove an exact terminal parent/attached-OCO/child graph as DATA."""
    request, consumed, purpose, inner = _marked_intent(target)
    cutoff = _read_set(target, observations)
    expected = inner["exact_order"]
    config = protective._one(observations, "config_before", _CONFIG, {})
    _need(
        config == protective._one(observations, "config_after", _CONFIG, {})
        and config.get("uid") == request.scope.account_id
        and config.get("mainUid") == target.main_uid
        and config.get("acctLv") == "2"
        and config.get("posMode") == inner["execution_binding"]["position_mode"]
    )
    entry, size, created, updated = _parent(observations, expected, consumed)
    leverage = request.risk_inputs.requested_leverage
    _need(facts.number(entry.get("lever"), positive=True) == leverage)
    algo, child_id, opposite = _terminal_algo(
        observations, expected, inner["protection_client_order_id"], size, leverage
    )
    _need(child_id != entry["ordId"])
    child = _child(observations, expected, algo, child_id, opposite, size, leverage)
    # The two stock entry roles use the same native reconciler page-chain
    # decoder as exit fills. These aliases do not change the captured pages.
    entry_pages = tuple(
        ("entry_" + role, page)
        for role, page in observations
        if role in {"fills_recent", "fills_history"}
    )
    entries, entry_size, entry_px, entry_fee = protective._fill_set(
        entry_pages, "entry", expected, entry["ordId"]
    )
    exits, exit_size, exit_px, exit_fee = protective._fill_set(
        observations, "exit", {**expected, "side": opposite}, child_id
    )
    _need(
        entry_size == exit_size == size
        and not set(entries) & set(exits)
        and not {row["billId"] for row in entries.values()}
        & {row["billId"] for row in exits.values()}
        and entry_px == facts.number(entry.get("avgPx"), positive=True)
        and exit_px == facts.number(child.get("avgPx"), positive=True)
    )
    last_entry = max(int(row["fillTime"]) for row in entries.values())
    first_exit = min(int(row["fillTime"]) for row in exits.values())
    exit_time = max(int(row["fillTime"]) for row in exits.values())
    limit = facts.number(expected["px"], positive=True)
    _need(
        all(
            created <= int(row["fillTime"]) <= updated
            and (
                facts.number(row["fillPx"], positive=True) <= limit
                if expected["side"] == "buy"
                else facts.number(row["fillPx"], positive=True) >= limit
            )
            for row in entries.values()
        )
        and last_entry
        <= int(algo["cTime"])
        <= int(algo["triggerTime"])
        <= int(child["cTime"])
        <= first_exit
        <= exit_time
        <= int(child["uTime"])
    )
    covered = request.coverage.execution
    stop = Fraction(covered.stop_loss)
    tp = facts.number(expected["attachAlgoOrds"][0]["tpTriggerPx"], positive=True)
    _need(stop < entry_px < tp if expected["side"] == "buy" else tp < entry_px < stop)
    flat_as_of = _account_evidence(observations, request, expected, config, exit_time)
    funding = _account_activity(
        observations, expected, entries, exits, created, exit_time, cutoff
    )
    return NativeRetrospectiveOCOExitAssessmentV1(
        canonical(
            {
                "version": VERSION,
                "classification": CLASSIFICATION,
                "reservation_id": target.reservation_id,
                "reservation_request_sha256": sha(target.request_json.encode()),
                "intent_sha256": target.intent_sha256,
                "durable_lineage_sha256": target.durable_lineage_sha256,
                "operator_request_sha256": purpose.operator_request_sha256,
                "entry_order_id": entry["ordId"],
                "protection_client_order_id": algo["algoClOrdId"],
                "protection_algo_id": algo["algoId"],
                "child_order_id": child_id,
                "trigger_side": algo["actualSide"],
                "contracts": facts.ratio(size),
                "entry_price": facts.ratio(entry_px),
                "exit_price": facts.ratio(exit_px),
                "entry_fees_signed": facts.ratio(entry_fee),
                "exit_fees_signed": facts.ratio(exit_fee),
                "funding_cash_signed": facts.ratio(funding),
                "funding_semantics": "bill_generation_cashflow_not_accrual_time",
                "flat_account_source_ms": flat_as_of,
                "evidence_basis": "retrospective_terminal_exchange_records",
                "prior_active_protection_state": None,
                "mfe": None,
                "mae": None,
                "metrics_complete": False,
                "source_authenticity_verified": False,
                "release_authority": False,
                "execution_authority": False,
                "order_retry_authority": False,
            }
        )
    )
