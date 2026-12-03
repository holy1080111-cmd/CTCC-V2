"""Ordinary preledger outcomes and motion of native owners without I/O."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app.trade_qualification import native_invocation_v2 as invocation
from app.trade_qualification import native_original_local_current55_v2 as original
from app.trade_qualification.models import GATE_ORDER, GateAssessment, QualificationGate


@pytest.mark.parametrize(
    "result_type",
    (
        original.local.precursor.OriginalCandidatePrecursorV2,
        original.local.precursor.OwnedOriginalCandidatePrecursorV3,
    ),
)
def test_documented_normal_precursor_refusal_and_unsafe_outcomes(result_type):
    owner = object()
    g1 = SimpleNamespace(passed=True, evaluation_sha256="a" * 64)
    base = {
        "admission": "DENY",
        "execution_authority": False,
        "g1": {"passed": True, "evaluation_sha256": g1.evaluation_sha256},
        "intent": None,
        "precursor_derived": False,
    }

    def decision(action, code, **override):
        payload = original.canonical(base | {"action": action, "code": code} | override)
        return original._precursor_no_trade(result_type(None, payload), g1, owner)

    assert decision("WAIT", "original_event_missing_or_rejected") == (
        original.NativeOriginalLocalNoTradeV2(
            owner, "WAIT", "original_event_missing_or_rejected"
        )
    )
    assert decision("NO_TRADE", "initial_G1_rejected") is None
    assert decision("NO_TRADE", "original_event_source_mismatch") is None
    assert decision("CANCEL", "original_event_missing_or_rejected") is None
    assert decision("WAIT", "original_event_missing_or_rejected", intent={}) is None
    assert (
        decision(
            "WAIT",
            "original_event_missing_or_rejected",
            g1={"passed": True, "evaluation_sha256": "b" * 64},
        )
        is None
    )


def _gate(kind, passed, code):
    return GateAssessment(
        report_id="synthetic-report",
        gate=kind,
        passed=passed,
        code=code,
        reason="Synthetic gate measurement",
        measured_values={"recorded": True},
    )


def test_accepts_only_expected_ordered_normal_gate_code():
    owner = object()
    base = tuple(_gate(kind, True, "passed") for kind in GATE_ORDER[:6])
    gate = _gate(QualificationGate.LOCATION, False, "reference_outside_entry_zone")
    assert original._gate_no_trade((*base, gate), owner) == (
        original.NativeOriginalLocalNoTradeV2(
            owner, "CANCEL", "reference_outside_entry_zone"
        )
    )
    assert (
        original._gate_no_trade(
            (*base, _gate(QualificationGate.LOCATION, False, "identity_mismatch")),
            owner,
        )
        is None
    )
    assert (
        original._gate_no_trade(
            (*base, _gate(QualificationGate.LOCATION, False, "stale_quote")), owner
        )
        is None
    )
    assert original._gate_no_trade((*base[:-1], gate), owner) is None
    assert original._gate_no_trade((*reversed(base), gate), owner) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("owner_matches", (True, False))
async def test_invocation_does_not_enter_g12_or_ledger_on_no_trade(
    monkeypatch, owner_matches
):
    owner = object()
    no_trade = original.NativeOriginalLocalNoTradeV2(
        owner if owner_matches else object(),
        "WAIT",
        "original_event_missing_or_rejected",
    )

    async def local_result():
        return no_trade

    continue_qualification = Mock(side_effect=AssertionError("would enter G12"))
    discard = Mock()
    monkeypatch.setattr(
        invocation, "complete_owned_native_invocation_v2", continue_qualification
    )
    monkeypatch.setattr(invocation.account, "discard_issued_account_owner_v1", discard)
    state = {"pending": local_result(), "issued_owner": owner}
    if owner_matches:
        assert await invocation._run_current55(state) is no_trade
        discard.assert_not_called()
    else:
        with pytest.raises(ValueError, match="native_current55_no_trade_owner_changed"):
            await invocation._run_current55(state)
        discard.assert_called_once_with(owner, key=original._SOURCE_KEY_V2)
    assert state == {}
    continue_qualification.assert_not_called()
