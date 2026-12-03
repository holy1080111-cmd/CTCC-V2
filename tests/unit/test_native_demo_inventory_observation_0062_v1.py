"""Synthetic reducer checks; no selector ownership or exchange proof is minted."""

from datetime import timedelta
from unittest.mock import AsyncMock

import pytest

from app.trade_qualification import account_capture as capture
from app.trade_qualification import account_collector as collector
from app.trade_qualification import native_demo_inventory_observation_0062_v1 as subject
from tests.unit.test_account_current_source_v7 import (
    current_plan_v7,
    empty_v7_pages,
)
from tests.unit.test_qualification_account_capture import config, row
from tests.unit.test_qualification_account_capture import verify as verify_packet
from tests.unit.test_qualification_account_v4 import records


def _packet(*, exposed=False, ip="8.8.8.8"):
    pages = empty_v7_pages()
    fixed = config(perm="read_only,trade", ip=ip)
    pages["config_before"] = [[fixed]]
    pages["config_after"] = [[fixed]]
    if exposed:
        pages["algo_chase"] = [[row("algo_chase")], []]
    plan, observations = records(
        selected=current_plan_v7(),
        pages=pages,
        streams=capture.V7_CURRENT_STREAMS,
    )
    packet = verify_packet(plan, observations)
    frozen = capture.freeze_demo_account_packet(
        packet, expected_plan_sha256=packet.plan_sha256
    )
    owned = collector._OwnedAccountCapture(
        collector._CAPTURE_ISSUER,
        packet,
        packet.completed_at + timedelta(milliseconds=1),
        ("a" * 64,) * len(packet.observations),
    )
    return plan, packet, frozen, owned


@pytest.mark.parametrize("exposed", [False, True])
def test_replayed_v7_current_query_counts_preserve_exposure_without_authority(exposed):
    plan, packet, frozen, owned = _packet(exposed=exposed)
    counts, expires, key_digest, consistency_digest = subject._verified_inventory(
        packet,
        frozen,
        plan=plan,
        barrier=packet.barrier_completed_at,
        owned=owned,
        observed_at=owned.completed_at + timedelta(milliseconds=1),
    )
    assert len(counts) == 10
    assert dict(counts)["algo_chase"] == int(exposed)
    assert sum(count for _, count in counts) == int(exposed)
    assert expires > owned.completed_at
    assert len(key_digest) == len(consistency_digest) == 64
    assert packet.account_complete is packet.execution_authority is False


@pytest.mark.parametrize("reason", ["unbound_ip", "synthetic_transport", "stale"])
def test_incomplete_provenance_cannot_be_observed_as_empty(reason):
    plan, packet, frozen, owned = _packet(
        ip="" if reason == "unbound_ip" else "8.8.8.8"
    )
    if reason == "synthetic_transport":
        owned = collector._OwnedAccountCapture(
            collector._CAPTURE_ISSUER,
            packet,
            owned.completed_at,
            (None,) * len(packet.observations),
        )
    observed_at = (
        packet.observations[0].body_completed_at + timedelta(seconds=31)
        if reason == "stale"
        else owned.completed_at + timedelta(milliseconds=1)
    )
    with pytest.raises(subject.NativeDemoInventoryObservation0062Error):
        subject._verified_inventory(
            packet,
            frozen,
            plan=plan,
            barrier=packet.barrier_completed_at,
            owned=owned,
            observed_at=observed_at,
        )


async def test_foreign_selection_refuses_before_any_collector_call(monkeypatch):
    collector_call = AsyncMock()
    monkeypatch.setattr(
        subject.collector, "_collect_owned_demo_account_records", collector_call
    )
    with pytest.raises(subject.NativeDemoInventoryObservation0062Error):
        await subject.observe_fresh_current_demo_inventory_0062_v1(
            object(), barrier_completed_at=_packet()[1].barrier_completed_at
        )
    collector_call.assert_not_awaited()
