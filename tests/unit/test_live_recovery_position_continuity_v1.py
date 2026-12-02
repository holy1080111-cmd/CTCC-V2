"""Synthetic custody-bound Live position continuity; no provider or database."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.domain.source_primitives import canonical, sha
from app.exchange.okx.live_account_current_chain_v1 import (
    LiveCurrentPositionsReadbackV1,
    LiveCurrentPositionV1,
)
from app.exchange.okx.live_account_history_page_v1 import (
    LiveAccountHistoryPageV1,
    live_account_history_page_receipt_document_v1,
    select_live_account_history_page_v1,
)
from app.exchange.okx.live_trade_read_page_v1 import (
    live_trade_read_receipt_v1,
    select_live_trade_read_v1,
)
from app.okx_live import recovery_position_continuity_v1 as subject
from tests import native_live_postsubmit_fixtures_v1 as raw
from tests.unit.test_live_recovery_fill_continuity_v1 import _fill

_BASE_MS = raw.BASE // 1_000_000
_OLD = "d" * 32
_CURRENT = "c" * 32
_OLD_CUSTODY = "a" * 64
_CURRENT_CUSTODY = "b" * 64
_FINAL = "5" * 32
_FINAL_CUSTODY = "4" * 64
_RESERVATION = "e" * 64
_INTENT = "f" * 64
_OLD_BINDING = "9" * 64


class _Lease:
    binding_id = raw.BINDING
    _pin = SimpleNamespace(origin=raw.ORIGIN)

    def verify_current(self):
        return None


@dataclass(frozen=True)
class _Assessment:
    outcome: str = "FULL_FILL_PROTECTED"
    exit_kind: str | None = None
    reservation_id: str = _RESERVATION
    intent_sha256: str = _INTENT
    order_id: str = "123"
    protection_algo_id: str = "456"
    average_price: Decimal = Decimal(100)
    raw_bank_sha256: str = "1" * 64
    exit_source_sha256: str | None = None


def _position(*, pos_id=17, mark=Decimal("100.5"), updated=80, body=85):
    row = canonical({"posId": str(pos_id), "instId": raw.INSTRUMENT})
    return LiveCurrentPositionV1(
        pos_id=pos_id,
        instrument_id=raw.INSTRUMENT,
        position_side="net",
        margin_mode="isolated",
        quantity=Decimal(1),
        available_quantity=Decimal(1),
        average_price=Decimal(100),
        mark_price=mark,
        leverage=Decimal(1),
        created_ms=_BASE_MS + 20,
        updated_ms=_BASE_MS + updated,
        canonical_row=row,
        row_sha256=sha(row),
        raw_body_sha256="2" * 64,
        page_metadata_sha256="3" * 64,
        body_completed=raw.stamp(body),
    )


def _capture():
    entry = _fill("801", "301", "123", 25, instId=raw.INSTRUMENT)
    algo = {"algoId": "456", "state": "live"}
    return SimpleNamespace(
        current_custody_sha256=_CURRENT_CUSTODY,
        current_pages=(
            SimpleNamespace(
                selector=SimpleNamespace(stream="positions"),
                raw_sha256="2" * 64,
            ),
            SimpleNamespace(
                selector=SimpleNamespace(stream="algo_oco"),
                raw_body=canonical({"code": "0", "data": [algo]}),
            ),
        ),
        protection=SimpleNamespace(raw_body=canonical({"code": "0", "data": [algo]})),
        fills=(SimpleNamespace(raw_body=canonical({"code": "0", "data": [entry]})),),
        validated_at=raw.stamp(90),
        raw_custody_sha256=sha(canonical(["8" * 64])),
    )


def _snapshot(position, *, old=False, completed_at=None):
    completed = raw.stamp(
        completed_at if completed_at is not None else 50 if old else 95
    )
    return LiveCurrentPositionsReadbackV1(
        receipt={
            "synthetic_mock": False,
            "capture_completed": completed.model_dump(),
        },
        account_uid="730058",
        main_uid="730058",
        origin=raw.ORIGIN,
        lease_binding_id=_OLD_BINDING if old else raw.BINDING,
        positions=(position,),
    )


def _proof(**changes):
    return canonical(
        {
            "outcome": "PROTECTED_HOLD",
            "reservation_id": _RESERVATION,
            "intent_sha256": _INTENT,
            "entry_order_id": "123",
            "protection_algo_id": "456",
            "protection_verified": True,
            "full_account_verified": True,
            "fills_complete": True,
            "current_custody_sha256": _OLD_CUSTODY,
            **changes,
        }
    )


def _state(*, proofs=(), old=None, current=None):
    state = {
        "intent": raw.intent(),
        "lease": _Lease(),
        "journal": SimpleNamespace(proofs=proofs),
        "capture_barrier": raw.stamp(60),
        "source_root": Path("C:/synthetic-live-source"),
        "evidence_root": Path("C:/synthetic-live-evidence"),
        "capture_id": _CURRENT,
    }
    archive = {_OLD: old, _CURRENT: current}
    return state, archive


def _bind_readback(monkeypatch, archive):
    observed = []

    def read(root, *, attempt_id, expected_custody_sha256):
        observed.append((root, attempt_id, expected_custody_sha256))
        assert root == Path("C:/synthetic-live-source")
        assert (
            expected_custody_sha256
            == {
                _OLD: _OLD_CUSTODY,
                _CURRENT: _CURRENT_CUSTODY,
                _FINAL: _FINAL_CUSTODY,
            }[attempt_id]
        )
        return archive[attempt_id]

    monkeypatch.setattr(subject, "read_live_current_positions_v1", read)
    return observed


def test_initial_locator_binds_current_typed_archive_and_exact_attempt(monkeypatch):
    state, archive = _state(current=_snapshot(_position()))
    calls = _bind_readback(monkeypatch, archive)
    written = []
    monkeypatch.setattr(
        subject,
        "publish_live_position_locator_v1",
        lambda root, **fields: written.append((root, fields)),
    )
    monkeypatch.setattr(
        subject,
        "read_live_position_locator_v1",
        lambda root, **fields: _CURRENT,
    )
    capture = _capture()
    assessment = _Assessment()
    subject.publish_initial_position_locator_v1(state, capture, assessment)
    subject.verify_initial_position_locator_v1(state, capture, assessment)
    assert len(calls) == 2
    assert written == [
        (
            state["evidence_root"],
            {
                "reservation_id": _RESERVATION,
                "intent_sha256": _INTENT,
                "custody_sha256": _CURRENT_CUSTODY,
                "attempt_id": _CURRENT,
            },
        )
    ]
    monkeypatch.setattr(
        subject, "read_live_position_locator_v1", lambda root, **fields: _OLD
    )
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject.verify_initial_position_locator_v1(state, capture, assessment)
    capture.current_pages = (
        SimpleNamespace(
            selector=SimpleNamespace(stream="positions"), raw_sha256="0" * 64
        ),
    )
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject.publish_initial_position_locator_v1(state, capture, assessment)
    assert len(written) == 1
    capture = _capture()
    capture.protection = SimpleNamespace(
        raw_body=canonical(
            {"code": "0", "data": [{"algoId": "456", "state": "effective"}]}
        )
    )
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject.publish_initial_position_locator_v1(state, capture, assessment)
    assert len(written) == 1


def test_legacy_hold_reopens_only_exact_proof_digest_and_unique_locator(monkeypatch):
    original = _position(updated=40, body=45)
    proof = _proof()
    state, archive = _state(proofs=(proof,), old=_snapshot(original, old=True))
    calls = _bind_readback(monkeypatch, archive)
    locator = []

    def find(root, *, custody_sha256):
        locator.append((root, custody_sha256))
        return _OLD

    monkeypatch.setattr(subject, "read_live_position_locator_v1", lambda *a, **k: None)
    monkeypatch.setattr(subject, "find_retained_live_current_attempt_v1", find)
    row, custody, proof_sha = subject._initial_position(state, _Assessment())
    assert row == original
    assert (custody, proof_sha) == (_OLD_CUSTODY, sha(proof))
    assert locator == [(state["source_root"], _OLD_CUSTODY)]
    assert calls == [(state["source_root"], _OLD, _OLD_CUSTODY)]
    state["journal"] = SimpleNamespace(proofs=(_proof(entry_order_id="999"),))
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject._initial_position(state, _Assessment())
    assert len(calls) == 1


@pytest.mark.parametrize("conflicting", (False, True), ids=("match", "conflict"))
def test_legacy_position_still_requires_all_later_signed_entry_fill_digests(
    monkeypatch, conflicting
):
    capture = _capture()
    actual = subject.entry_fill_digest_v1(capture)
    original = _position(updated=40, body=45)
    current = _position()
    oldest = _proof()
    state, archive = _state(
        proofs=(
            oldest,
            _proof(entry_fills_sha256=actual, current_custody_sha256="6" * 64),
            _proof(
                entry_fills_sha256="0" * 64 if conflicting else actual,
                current_custody_sha256="7" * 64,
            ),
        ),
        old=_snapshot(original, old=True),
        current=_snapshot(current),
    )
    calls = _bind_readback(monkeypatch, archive)
    monkeypatch.setattr(subject, "read_live_position_locator_v1", lambda *a, **k: _OLD)

    if conflicting:
        with pytest.raises(
            ValueError, match="native_live_position_continuity_unavailable"
        ):
            subject._positions(state, capture, _Assessment(), raw.stamp(100))
        assert not any(attempt == _CURRENT for _, attempt, _ in calls)
    else:
        assert subject._positions(state, capture, _Assessment(), raw.stamp(100)) == (
            original,
            current,
            _OLD_CUSTODY,
            sha(oldest),
        )
        assert [attempt for _, attempt, _ in calls] == [_OLD, _CURRENT]


@pytest.mark.parametrize("change", (None, "position", "updated", "fill", "journal"))
def test_same_task_close_renewal_requires_original_position_and_entry_fills(
    monkeypatch, change
):
    original_capture, renewed_capture = _capture(), _capture()
    proof = _proof(entry_fills_sha256=subject.entry_fill_digest_v1(original_capture))
    original_state, _ = _state(proofs=(proof,))
    assessment = _Assessment()
    original_state.update(
        capture=original_capture, assessed_facts=assessment, proof_json=proof
    )
    renewed_state = {**original_state, "capture_id": "8" * 32}
    if change == "journal":
        renewed_state["journal"] = SimpleNamespace(proofs=())
    original_position = _position(updated=40, body=45)
    renewed_position = _position(
        pos_id=18 if change == "position" else 17,
        updated=41 if change == "updated" else 40,
    )
    if change == "fill":
        renewed_capture.fills = (
            SimpleNamespace(
                raw_body=canonical(
                    {"code": "0", "data": [_fill("801", "303", "123", 25)]}
                ),
            ),
        )
    checked = []

    def read_position(state, capture, facts):
        assert facts == assessment
        checked.append(capture)
        if state is original_state:
            assert capture is original_capture
            return original_position
        assert state is renewed_state and capture is renewed_capture
        return renewed_position

    monkeypatch.setattr(subject, "_check_entry_position", read_position)
    if change is None:
        subject.verify_renewed_position_continuity_v1(
            original_state, renewed_state, renewed_capture, assessment
        )
        assert checked == [original_capture, renewed_capture]
    else:
        with pytest.raises(
            ValueError, match="native_live_position_continuity_unavailable"
        ):
            subject.verify_renewed_position_continuity_v1(
                original_state, renewed_state, renewed_capture, assessment
            )


@pytest.mark.parametrize(
    "changed",
    (
        "pos_id",
        "created_ms",
        "quantity",
        "mark_price",
        "account_uid",
        "main_uid",
        "origin",
        "lease_binding_id",
        "updated_ms",
    ),
)
def test_second_fresh_open_position_refuses_changed_identity_or_geometry(
    monkeypatch, changed
):
    original = _position(updated=40, body=45)
    current = _position()
    snapshot = _snapshot(current)
    if changed in {"account_uid", "main_uid", "origin", "lease_binding_id"}:
        snapshot = replace(snapshot, **{changed: "other"})
    else:
        value = {
            "pos_id": 18,
            "created_ms": _BASE_MS + 21,
            "quantity": Decimal(2),
            "mark_price": Decimal(110),
            "updated_ms": _BASE_MS + 100,
        }[changed]
        snapshot = replace(snapshot, positions=(replace(current, **{changed: value}),))
    state, archive = _state(
        proofs=(_proof(),), old=_snapshot(original, old=True), current=snapshot
    )
    _bind_readback(monkeypatch, archive)
    monkeypatch.setattr(subject, "read_live_position_locator_v1", lambda *a, **k: _OLD)
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject._positions(
            state,
            _capture(),
            _Assessment(),
            raw.stamp(100),
        )


def test_second_fresh_open_position_preserves_original_row_binding(monkeypatch):
    original = _position(updated=40, body=45)
    current = _position()
    state, archive = _state(
        proofs=(_proof(),),
        old=_snapshot(original, old=True),
        current=_snapshot(current),
    )
    calls = _bind_readback(monkeypatch, archive)
    monkeypatch.setattr(subject, "read_live_position_locator_v1", lambda *a, **k: _OLD)
    retained, fresh, custody, proof_sha = subject._positions(
        state,
        _capture(),
        _Assessment(),
        raw.stamp(100),
    )
    assert (retained, fresh, custody, proof_sha) == (
        original,
        current,
        _OLD_CUSTODY,
        sha(_proof()),
    )
    assert [call[1] for call in calls] == [_OLD, _CURRENT]


def test_terminal_requires_prior_authoritative_hold_before_any_current_read(
    monkeypatch,
):
    state, archive = _state(current=_snapshot(_position()))
    calls = _bind_readback(monkeypatch, archive)
    terminal = replace(
        _Assessment(), outcome="RECONCILED_FLAT", exit_kind="original_oco"
    )
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject._positions(
            state,
            _capture(),
            terminal,
            raw.stamp(100),
        )
    assert calls == []


def _history_pages(entry):
    from dataclasses import replace

    from app.exchange.okx.live_account_config_observation_v1 import _header_digest

    def page(rows, at, *, after=None):
        selector = select_live_account_history_page_v1(
            "fills_history",
            begin_ms=str(_BASE_MS + 10),
            end_ms=str(_BASE_MS + 99),
            inst_type="SWAP",
            after=after,
        )
        fields = raw._common(rows, at)
        fields["headers_sha256"] = _header_digest(fields["raw_headers"])
        observed = LiveAccountHistoryPageV1(
            selector=selector,
            row_ids=tuple(row["billId"] for row in rows),
            row_count=len(rows),
            empty_page=not rows,
            **fields,
        )
        observed = replace(
            observed, synthetic_mock=False, tls_certificate_sha256="4" * 64
        )
        return replace(
            observed,
            receipt_sha256=sha(
                canonical(live_account_history_page_receipt_document_v1(observed))
            ),
        )

    return page((entry,), 200), page((), 710, after=entry["billId"])


def _real_page(page):
    return replace(page, synthetic_mock=False, tls_certificate_sha256="4" * 64)


def _retained(pages):
    return tuple(
        {
            "raw_body_sha256": page.raw_sha256,
            "request_signature_sha256": page.request_signature_sha256,
            "stamps": [stamp.model_dump() for stamp in page.stamps[:5]],
            "lease_binding_id": page.lease_binding_id,
        }
        for page in pages
    )


def _final_confirmation_edges(monkeypatch, state, archive):
    before = _real_page(raw.config(2100))
    after = _real_page(raw.config(2200))
    algo_row = {"algoId": "456", "state": "live"}
    pages = (
        _real_page(raw.current("orders_pending", (), 2120)),
        _real_page(raw.current("algo_oco", (algo_row,), 2140)),
    )
    algo = _real_page(
        raw.trade(
            select_live_trade_read_v1(
                "algo", instrument_id=raw.INSTRUMENT, algo_id="456"
            ),
            (algo_row,),
            2300,
        )
    )
    algo = replace(
        algo, receipt_sha256=sha(canonical(live_trade_read_receipt_v1(algo)))
    )
    final_snapshot = _snapshot(
        replace(_position(), body_completed=raw.stamp(2150)), completed_at=2250
    )
    archive[_FINAL] = final_snapshot
    state["position_final_readback"] = (
        _FINAL,
        canonical({"custody_sha256": _FINAL_CUSTODY, "synthetic_mock": False}),
        algo,
        raw.stamp(2400),
    )
    edge = {"before": before, "after": after, "pages": pages, "algo": algo}
    monkeypatch.setattr(
        subject,
        "_current_original_pages",
        lambda root, attempt, receipt, lease: (
            edge["before"],
            edge["after"],
            edge["pages"],
        ),
    )
    monkeypatch.setattr(
        subject, "verify_live_trade_read_page_v1", lambda page, *, lease: None
    )
    return edge


def test_independent_continuity_evidence_replay_rechecks_raw_window(monkeypatch):
    entry = _fill("801", "301", "123", 25, instId=raw.INSTRUMENT)
    pages = _history_pages(entry)
    state, archive = _state(
        proofs=(_proof(),),
        old=_snapshot(_position(updated=40, body=45), old=True),
        current=_snapshot(_position()),
    )
    _bind_readback(monkeypatch, archive)
    monkeypatch.setattr(subject, "read_live_position_locator_v1", lambda *a, **k: _OLD)
    state["recovery_history"] = SimpleNamespace(
        intent_recorded_at=datetime(1970, 1, 1, tzinfo=UTC)
        + timedelta(milliseconds=_BASE_MS + 10)
    )
    state["raw_captures"] = [(None, "8" * 64)]
    state["position_history_readback"] = (
        raw.stamp(100),
        raw.stamp(2000),
        (("7" * 32, canonical({"synthetic_mock": False, "custody_sha256": "6" * 64})),),
    )
    state["client"] = object()
    history_before = _real_page(raw.config(150))
    history_after = _real_page(raw.config(850))
    monkeypatch.setattr(
        subject.controlled,
        "_archive_readback",
        lambda root, attempt, receipt, selector, lease: (
            history_before,
            history_after,
            pages,
        ),
    )
    monkeypatch.setattr(
        subject, "verify_live_account_config_readback_v1", lambda config, *, lease: None
    )
    capture = _capture()
    assessment = _Assessment()
    final_edge = _final_confirmation_edges(monkeypatch, state, archive)
    retained_rows = _retained(
        (
            history_before,
            *pages,
            history_after,
            final_edge["before"],
            *final_edge["pages"],
            final_edge["after"],
            final_edge["algo"],
        )
    )
    history_proof = subject._window_receipt(
        state, capture, assessment, retained=retained_rows
    )
    proof = subject._confirmation_receipt(
        state, capture, assessment, history_proof, retained=retained_rows
    )
    document = subject.decode(proof, maximum=8192)
    assert (
        document["original_position_row_sha256"]
        == _position(updated=40, body=45).row_sha256
    )
    assert document["observed_position_row_sha256"] == _position().row_sha256
    assert document["original_proof_sha256"] == sha(_proof())
    assert document["fill_window_archives"] == [["7" * 32, "6" * 64]]
    assert document["final_account_attempt_id"] == _FINAL
    assert document["final_account_custody_sha256"] == _FINAL_CUSTODY
    assert document["final_position_row_sha256"] == _position().row_sha256
    assert document["execution_authority"] is document["resolution_authority"] is False
    original_final = archive[_FINAL]
    archive[_FINAL] = replace(
        original_final,
        positions=(replace(original_final.positions[0], updated_ms=_BASE_MS + 81),),
    )
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject._confirmation_receipt(state, capture, assessment, history_proof)
    archive[_FINAL] = original_final
    original_pages = final_edge["pages"]
    final_edge["pages"] = (
        original_pages[0],
        _real_page(
            raw.current("algo_oco", ({"algoId": "457", "state": "live"},), 2140)
        ),
    )
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject._confirmation_receipt(state, capture, assessment, history_proof)
    final_edge["pages"] = original_pages
    state["position_continuity_sha256"] = sha(proof)
    stored = {sha(proof): proof}
    monkeypatch.setattr(
        subject,
        "read_live_lifecycle_blob_v1",
        lambda root, digest, *, domain: stored[digest],
    )
    replayed = subject.replay_live_position_continuity_v1(
        state, capture, assessment, retained=retained_rows
    )
    assert replayed.raw_bank_sha256 == sha(
        canonical([assessment.raw_bank_sha256, sha(proof)])
    )
    stored[sha(proof)] = proof + b" "
    with pytest.raises(ValueError, match="native_live_position_continuity_unavailable"):
        subject.replay_live_position_continuity_v1(
            state, capture, assessment, retained=retained_rows
        )
