"""Reopen the signed Live hold and replay the complete intervening SWAP fills."""

import secrets
from dataclasses import replace

from app.domain.source_primitives import (
    ClockStamp,
    canonical,
    decode,
    sha,
    validate_stamps,
)
from app.exchange.okx import live_account_history_chain_v1 as history
from app.exchange.okx.live_account_config_observation_v1 import (
    _stamp,
    verify_live_account_config_readback_v1,
)
from app.exchange.okx.live_account_current_chain_v1 import (
    collect_live_current_account_v1,
    read_live_current_positions_v1,
)
from app.exchange.okx.live_trade_read_page_v1 import (
    observe_live_trade_read_page_v1,
    select_live_trade_read_v1,
    verify_live_trade_read_page_v1,
)
from app.okx_live import controlled_close_recovery_v1 as controlled
from app.okx_live import recovery_fill_continuity_v1 as fills
from app.okx_live.lifecycle_custody_v1 import (
    find_retained_live_current_attempt_v1,
    publish_live_lifecycle_blob_v1,
    publish_live_position_locator_v1,
    read_live_lifecycle_blob_v1,
    read_live_position_locator_v1,
)
from app.okx_live.postsubmit_capture_v1 import _current_original_pages, _rows


def _need(condition):
    if condition is not True:
        raise ValueError("native_live_position_continuity_unavailable") from None


def requires_position_continuity_v1(assessment):
    return assessment.outcome == "FULL_FILL_PROTECTED" or (
        assessment.outcome == "RECONCILED_FLAT"
        and assessment.exit_kind == "original_oco"
    )


def _check_account(state, snapshot):
    intent, lease = state["intent"], state["lease"]
    _need(
        snapshot.receipt["synthetic_mock"] is False
        and snapshot.account_uid == intent.account_uid
        and snapshot.main_uid == intent.main_uid
        and snapshot.origin == lease._pin.origin
    )


def _open_position(snapshot, intent):
    rows = tuple(row for row in snapshot.positions if row.quantity != 0)
    _need(len(rows) == 1)
    row = rows[0]
    _need(
        row.instrument_id == intent.instrument_id
        and row.position_side == "net"
        and row.margin_mode == "isolated"
        and row.leverage == intent.leverage
        and row.quantity
        == (intent.contracts if intent.direction == "long" else -intent.contracts)
        and row.mark_price is not None
        and row.average_price is not None
        and row.created_ms is not None
        and row.updated_ms is not None
        and row.created_ms <= row.updated_ms <= row.body_completed.utc_ns // 1_000_000
    )
    _need(
        intent.stop_loss < row.mark_price < intent.take_profit
        if intent.direction == "long"
        else intent.take_profit < row.mark_price < intent.stop_loss
    )
    return row


def _initial_position(state, assessment, *, fill_digest=None):
    first_proof = None
    for raw in state["journal"].proofs:
        proof = decode(raw, maximum=65536)
        if proof.get("outcome") != "PROTECTED_HOLD":
            continue
        _need(
            proof.get("reservation_id") == assessment.reservation_id
            and proof.get("intent_sha256") == assessment.intent_sha256
            and proof.get("entry_order_id") == assessment.order_id
            and proof.get("protection_algo_id") == assessment.protection_algo_id
            and proof.get("protection_verified") is True
            and proof.get("full_account_verified") is True
            and proof.get("fills_complete") is True
        )
        if "entry_fills_sha256" in proof:
            _need(
                fill_digest is not None and proof["entry_fills_sha256"] == fill_digest
            )
        if first_proof is None:
            first_proof = proof, sha(raw)
    if first_proof is None:
        return None, None, None
    proof, proof_digest = first_proof
    custody = proof["current_custody_sha256"]
    attempt = read_live_position_locator_v1(
        state["evidence_root"],
        reservation_id=assessment.reservation_id,
        intent_sha256=assessment.intent_sha256,
        custody_sha256=custody,
    )
    if attempt is None:
        attempt = find_retained_live_current_attempt_v1(
            state["source_root"], custody_sha256=custody
        )
    retained = read_live_current_positions_v1(
        state["source_root"], attempt_id=attempt, expected_custody_sha256=custody
    )
    _check_account(state, retained)
    completed = ClockStamp.model_validate(retained.receipt["capture_completed"])
    _need(
        retained.lease_binding_id != state["lease"].binding_id
        and completed.utc_ns < state["capture_barrier"].utc_ns
    )
    original = _open_position(retained, state["intent"])
    _need(original.average_price == assessment.average_price)
    return original, custody, proof_digest


def _current_position(state, capture):
    observed = read_live_current_positions_v1(
        state["source_root"],
        attempt_id=state["capture_id"],
        expected_custody_sha256=capture.current_custody_sha256,
    )
    _check_account(state, observed)
    _need(observed.lease_binding_id == state["lease"].binding_id)
    position = _open_position(observed, state["intent"])
    pages = tuple(
        page for page in capture.current_pages if page.selector.stream == "positions"
    )
    _need(len(pages) == 1 and pages[0].raw_sha256 == position.raw_body_sha256)
    return position


def _locator_fields(capture, assessment):
    return {
        "reservation_id": assessment.reservation_id,
        "intent_sha256": assessment.intent_sha256,
        "custody_sha256": capture.current_custody_sha256,
    }


def publish_initial_position_locator_v1(state, capture, assessment):
    _check_entry_position(state, capture, assessment)
    _checked_active_algo(
        capture.current_pages, _rows(capture.protection), assessment.protection_algo_id
    )
    publish_live_position_locator_v1(
        state["evidence_root"],
        **_locator_fields(capture, assessment),
        attempt_id=state["capture_id"],
    )


def verify_initial_position_locator_v1(state, capture, assessment):
    _check_entry_position(state, capture, assessment)
    _checked_active_algo(
        capture.current_pages, _rows(capture.protection), assessment.protection_algo_id
    )
    _need(
        read_live_position_locator_v1(
            state["evidence_root"], **_locator_fields(capture, assessment)
        )
        == state["capture_id"]
    )


def verify_renewed_position_continuity_v1(
    original_state, renewed_state, renewed_capture, renewed_assessment
):
    """Bind the same-task close preflight to the already signed protected entry."""
    original_capture = original_state["capture"]
    original_assessment = original_state["assessed_facts"]
    _need(
        original_state["proof_json"] in renewed_state["journal"].proofs
        and original_assessment.outcome
        == renewed_assessment.outcome
        == "FULL_FILL_PROTECTED"
        and original_assessment.reservation_id == renewed_assessment.reservation_id
        and original_assessment.intent_sha256 == renewed_assessment.intent_sha256
        and original_assessment.order_id == renewed_assessment.order_id
        and original_assessment.protection_algo_id
        == renewed_assessment.protection_algo_id
        and entry_fill_digest_v1(original_capture)
        == entry_fill_digest_v1(renewed_capture)
    )
    original = _check_entry_position(
        original_state, original_capture, original_assessment
    )
    renewed = _check_entry_position(renewed_state, renewed_capture, renewed_assessment)
    _need(
        renewed.pos_id == original.pos_id
        and renewed.created_ms == original.created_ms
        and renewed.updated_ms == original.updated_ms
        and renewed.average_price == original.average_price
    )


def _positions(state, capture, assessment, cutoff):
    original, original_custody, original_proof = _initial_position(
        state, assessment, fill_digest=entry_fill_digest_v1(capture)
    )
    if assessment.outcome == "RECONCILED_FLAT":
        _need(original is not None)
        return original, None, original_custody, original_proof
    current = _current_position(state, capture)
    _need(
        _entry_fill_latest_ms(capture)
        <= current.updated_ms
        < cutoff.utc_ns // 1_000_000
        and current.average_price == assessment.average_price
    )
    if original is not None:
        _need(
            current.pos_id == original.pos_id
            and current.created_ms == original.created_ms
            and current.average_price == original.average_price
        )
    return original, current, original_custody, original_proof


def _window_start(state):
    # The committed intent precedes any possible original order. Do not
    # substitute the fresh read time or fabricate an original POST time.
    return str(controlled._ms(state["recovery_history"].intent_recorded_at))


def _window_receipt(state, capture, assessment, *, retained=None):
    cutoff, validated, archives = state["position_history_readback"]
    lease, intent = state["lease"], state["intent"]
    lease.verify_current()
    _need(
        cutoff.utc_ns >= capture.validated_at.utc_ns
        and cutoff.monotonic_ns >= capture.validated_at.monotonic_ns
    )
    original, observed, old_custody, old_proof = _positions(
        state, capture, assessment, cutoff
    )
    begin = _window_start(state)
    selectors = fills.live_recovery_fill_history_partitions_v1(begin, cutoff=cutoff)
    _need(len(archives) == len(selectors))
    pages, commitments = [], []
    for (attempt, raw), selector in zip(archives, selectors, strict=True):
        receipt = decode(raw, maximum=8192)
        _need(canonical(receipt) == raw and receipt["synthetic_mock"] is False)
        before, after, source_pages = controlled._archive_readback(
            state["source_root"], attempt, receipt, selector, lease
        )
        for config in (before, after):
            verify_live_account_config_readback_v1(config, lease=lease)
        if retained is not None:
            _require_lifecycle_raw(retained, (before, *source_pages, after))
        pages.extend(source_pages)
        commitments.append([attempt, receipt["custody_sha256"]])
    result = fills.verify_live_recovery_fill_continuity_v1(
        tuple(pages),
        instrument_id=intent.instrument_id,
        begin_ms=begin,
        barrier=state["capture_barrier"],
        cutoff=cutoff,
        validated_at=validated,
        origin=lease._pin.origin,
        binding=lease.binding_id,
        entry_fills=tuple(row for page in capture.fills for row in _rows(page)),
        exit_fills=tuple(
            row
            for page in (
                capture.exit_fills if assessment.outcome == "RECONCILED_FLAT" else ()
            )
            for row in _rows(page)
        ),
    )
    return canonical(
        {
            "schema": "ctcc.native_live.position_continuity.v1",
            "reservation_id": assessment.reservation_id,
            "intent_sha256": assessment.intent_sha256,
            "outcome": assessment.outcome,
            "original_proof_sha256": old_proof,
            "original_position_custody_sha256": old_custody,
            "original_position_row_sha256": original.row_sha256 if original else None,
            "observed_position_row_sha256": observed.row_sha256 if observed else None,
            "current_custody_sha256": capture.current_custody_sha256,
            "fill_window_begin_ms": begin,
            "fill_window_end_ms": str(cutoff.utc_ns // 1_000_000 - 1),
            "fill_window_archives": commitments,
            "fill_continuity_sha256": result.continuity_sha256,
            "execution_authority": False,
            "resolution_authority": False,
        }
    )


def entry_fill_digest_v1(capture):
    rows = tuple(row for page in capture.fills for row in _rows(page))
    by_id = {row["billId"]: row for row in rows}
    _need(bool(rows) and len(rows) == len(by_id))
    return sha(canonical(by_id))


def _entry_fill_latest_ms(capture):
    return max(int(row["fillTime"]) for page in capture.fills for row in _rows(page))


def _check_entry_position(state, capture, assessment):
    position = _current_position(state, capture)
    _need(
        position.average_price == assessment.average_price
        and position.updated_ms >= _entry_fill_latest_ms(capture)
    )
    return position


def _untriggered(rows):
    _need(len(rows) == 1)
    row = rows[0]
    _need(
        row.get("state") == "live"
        and row.get("ordId") in (None, "")
        and row.get("ordIdList") in (None, [])
        and row.get("subAlgoIdList") in (None, [])
        and row.get("triggerTime") in (None, "", "0")
        and row.get("actualSide") in (None, "")
        and row.get("actualSz") in (None, "", "0")
        and row.get("failCode") in (None, "", "0")
    )


def _checked_active_algo(pages, active, expected_algo_id):
    pending = tuple(
        row
        for page in pages
        if page.selector.stream == "orders_pending"
        or page.selector.stream.startswith("algo_")
        for row in _rows(page)
    )
    _untriggered(pending)
    _untriggered(active)
    _need(
        active[0]["algoId"] == expected_algo_id
        and all(
            pending[0].get(name) == active[0].get(name)
            for name in (
                "algoId",
                "algoClOrdId",
                "instId",
                "posSide",
                "tdMode",
                "side",
                "ordType",
                "state",
                "sz",
                "tpTriggerPx",
                "slTriggerPx",
                "tpTriggerPxType",
                "slTriggerPxType",
                "tpOrdPx",
                "slOrdPx",
                "closeFraction",
                "actualSz",
                "reduceOnly",
                "cTime",
            )
        )
    )


def _require_lifecycle_raw(retained, pages):
    for page in pages:
        _need(page.synthetic_mock is False)
        stamps = [stamp.model_dump() for stamp in page.stamps[:5]]
        _need(
            any(
                item["raw_body_sha256"] == page.raw_sha256
                and item["request_signature_sha256"] == page.request_signature_sha256
                and item["stamps"] == stamps
                and item["lease_binding_id"] == page.lease_binding_id
                for item in retained
            )
        )


def _exact_algo_selector(state, assessment):
    return select_live_trade_read_v1(
        "algo",
        instrument_id=state["intent"].instrument_id,
        algo_id=assessment.protection_algo_id,
    )


async def _capture_final_readback(state, assessment):
    attempt = secrets.token_hex(16)
    client, lease = state["client"], state["lease"]
    receipt = await collect_live_current_account_v1(
        client, lease, private_root=state["source_root"], attempt_id=attempt
    )
    algo = await observe_live_trade_read_page_v1(
        client, lease, _exact_algo_selector(state, assessment)
    )
    verify_live_trade_read_page_v1(algo, lease=lease)
    state["position_final_readback"] = attempt, canonical(receipt), algo, _stamp()


def _confirmation_receipt(state, capture, assessment, history_raw, *, retained=None):
    attempt, receipt_raw, algo, completed = state["position_final_readback"]
    cutoff, history_completed, _ = state["position_history_readback"]
    lease = state["lease"]
    receipt = decode(receipt_raw, maximum=8192)
    _need(canonical(receipt) == receipt_raw and receipt["synthetic_mock"] is False)
    before, after, pages = _current_original_pages(
        state["source_root"], attempt, receipt, lease
    )
    verify_live_trade_read_page_v1(algo, lease=lease)
    validate_stamps(
        tuple(
            stamp.model_dump()
            for stamp in (
                history_completed,
                before.stamps[0],
                after.stamps[-1],
                *algo.stamps,
                completed,
            )
        )
    )
    _need(
        history_completed.utc_ns < before.stamps[0].utc_ns
        and history_completed.monotonic_ns < before.stamps[0].monotonic_ns
        and after.stamps[-1].utc_ns < algo.stamps[0].utc_ns
        and after.stamps[-1].monotonic_ns < algo.stamps[0].monotonic_ns
        and algo.selector == _exact_algo_selector(state, assessment)
    )
    snap = read_live_current_positions_v1(
        state["source_root"],
        attempt_id=attempt,
        expected_custody_sha256=receipt["custody_sha256"],
    )
    _check_account(state, snap)
    _need(snap.lease_binding_id == lease.binding_id)
    row_digest = None
    if assessment.outcome == "FULL_FILL_PROTECTED":
        position = _open_position(snap, state["intent"])
        earlier = _current_position(state, capture)
        _need(
            position.pos_id == earlier.pos_id
            and position.created_ms == earlier.created_ms
            and position.updated_ms == earlier.updated_ms
            and position.updated_ms < cutoff.utc_ns // 1_000_000
            and position.average_price == earlier.average_price
        )
        active = _rows(algo)
        _checked_active_algo(pages, active, assessment.protection_algo_id)
        _need(active == _rows(capture.protection))
        row_digest = position.row_sha256
    else:
        _need(
            receipt["no_open_positions_or_pending_orders_observed"] is True
            and all(row.quantity == 0 for row in snap.positions)
            and _rows(algo) == _rows(capture.protection_after)
        )
    if retained is not None:
        _require_lifecycle_raw(retained, (before, *pages, after, algo))
    return canonical(
        {
            **decode(history_raw, maximum=32768),
            "final_account_attempt_id": attempt,
            "final_account_custody_sha256": receipt["custody_sha256"],
            "final_algo_receipt_sha256": algo.receipt_sha256,
            "final_position_row_sha256": row_digest,
            "history_validated_at": history_completed.model_dump(),
            "final_observed_at": completed.model_dump(),
        }
    )


def live_position_confirmation_at_v1(state):
    return state["position_final_readback"][3]


async def capture_live_position_continuity_v1(state, capture, assessment):
    """Collect zero-retry history in the existing stopped recovery lease."""
    cutoff = _stamp()
    selectors = fills.live_recovery_fill_history_partitions_v1(
        _window_start(state), cutoff=cutoff
    )
    archives = []
    for selector in selectors:
        attempt = secrets.token_hex(16)
        receipt = await history.collect_live_account_history_v1(
            state["client"],
            state["lease"],
            selector,
            private_root=state["source_root"],
            attempt_id=attempt,
        )
        archives.append((attempt, canonical(receipt)))
    _need("position_history_readback" not in state)
    state["position_history_readback"] = (cutoff, _stamp(), tuple(archives))
    history_raw = _window_receipt(state, capture, assessment)
    await _capture_final_readback(state, assessment)
    raw = _confirmation_receipt(state, capture, assessment, history_raw)
    publish_live_lifecycle_blob_v1(
        state["evidence_root"], raw, domain="position-continuity"
    )
    state["position_continuity_sha256"] = sha(raw)
    if assessment.outcome == "FULL_FILL_PROTECTED":
        publish_live_position_locator_v1(
            state["evidence_root"],
            reservation_id=assessment.reservation_id,
            intent_sha256=assessment.intent_sha256,
            custody_sha256=capture.current_custody_sha256,
            attempt_id=state["capture_id"],
        )
    return replace(
        capture,
        raw_custody_sha256=sha(canonical([row[1] for row in state["raw_captures"]])),
    ), _bound_assessment(assessment, sha(raw))


def _bound_assessment(assessment, digest):
    bank = sha(canonical([assessment.raw_bank_sha256, digest]))
    return replace(
        assessment,
        raw_bank_sha256=bank,
        exit_source_sha256=(
            sha(canonical([assessment.exit_source_sha256, digest]))
            if assessment.exit_source_sha256 is not None
            else None
        ),
    )


def replay_live_position_continuity_v1(state, capture, assessment, *, retained):
    """Recompute exact DATA against re-opened custody before SQL signing."""
    history_raw = _window_receipt(state, capture, assessment, retained=retained)
    raw = _confirmation_receipt(
        state, capture, assessment, history_raw, retained=retained
    )
    digest = state["position_continuity_sha256"]
    _need(
        sha(raw) == digest
        and read_live_lifecycle_blob_v1(
            state["evidence_root"], digest, domain="position-continuity"
        )
        == raw
        and capture.raw_custody_sha256
        == sha(canonical([row[1] for row in state["raw_captures"]]))
    )
    return _bound_assessment(assessment, digest)
