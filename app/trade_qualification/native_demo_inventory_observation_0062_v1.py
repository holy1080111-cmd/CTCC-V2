"""Fresh stopped Demo inventory evidence from the original signed read lease.

This reads the V7 current query set and retains its raw packet. Empty queried
inventories are an observation, not account flatness, registration proof, a
portfolio revision, or permission to Arm or submit an order.
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Literal

from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import native_database_profile_v1 as profiles
from app.domain.native_clock import native_stamp
from app.domain.source_primitives import canonical, sha, utc_from_ns, validate_stamps
from app.trade_qualification import account_api_key_policy as key_policy
from app.trade_qualification import account_capture as capture
from app.trade_qualification import account_collector as collector
from app.trade_qualification import account_consistency as consistency
from app.trade_qualification import account_current_source_verifier as current_policy
from app.trade_qualification.account_runtime import ControlledDemoAccountSession

_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_INVENTORY = current_policy.V7_INVENTORY_STREAMS
_EXPECTED_GAPS = set(capture._BASE_GAPS) - {"non_swap_history_not_requested"} | {
    "all_product_metadata_coverage_unverified",
    "separate_history_source_join_required",
    # Config, instrument and leverage rows have no documented update time.
    # Current exposure and balance rows are checked separately below.
    "source_clock_coverage_incomplete",
}
_AGE_SECONDS = 30


class NativeDemoInventoryObservation0062Error(ValueError):
    """Fixed refusal; no account row, identity, URL or credential is rendered."""


@dataclass(frozen=True, slots=True, repr=False)
class NativeDemoCurrentInventory0062V1:
    status: Literal[
        "OBSERVED_EMPTY_CURRENT_QUERIES", "OBSERVED_EXPOSURE_CURRENT_QUERIES"
    ]
    observed_at: datetime
    expires_at: datetime
    counts: tuple[tuple[str, int], ...]
    packet_sha256: str
    plan_sha256: str
    digest: str
    observation_bytes: bytes = field(repr=False, compare=False)
    packet_bytes: bytes = field(repr=False, compare=False)
    account_complete: Literal[False] = field(default=False, init=False)
    source_authenticity_verified: Literal[False] = field(default=False, init=False)
    flat_start_permission: Literal[False] = field(default=False, init=False)
    execution_authority: Literal[False] = field(default=False, init=False)
    admission: Literal["DENY"] = field(default="DENY", init=False)


def _need(condition: bool) -> None:
    if condition is not True:
        raise NativeDemoInventoryObservation0062Error(
            "db0062_current_inventory_observation_refused"
        ) from None


def _clock() -> datetime:
    return utc_from_ns(native_stamp()["utc_ns"])


def _current_plan(selection, state, barrier):
    record = state["record"]
    original = record.current_plan
    _need(
        type(record) is selectors.ConfiguredDemoIdentityRecordV2
        and type(original) is capture.CurrentDemoAccountCapturePlanV7
        and original is state["evidence"].current_plan
        and record.read_session is state["read_session"]
        and record.private_client is state["private_client"]
        and record.scope_config is state["evidence"].scope_config
        and state["purpose_0056"] is selectors._RUNTIME_RESTART_OBSERVE_0062
        and selectors._selection_database_profile_0056(selection)
        in (profiles.DB0062, profiles.DB0063)
        and original.environment == "demo"
        and original.registration_region == "global"
        and original.origin == selectors._ORIGIN
        and original.expected_uid == record.scope_config.expected_uid
        and original.expected_main_uid == record.scope_config.expected_main_uid
    )
    started = native_stamp()
    validate_stamps((state["received_stamp"], started))
    created = utc_from_ns(started["utc_ns"])
    _need(created > barrier and created >= original.created_at)
    document = original.model_dump(mode="python", round_trip=True)
    document.update(plan_id="restart-current62-" + uuid.uuid4().hex, created_at=created)
    plan = capture.CurrentDemoAccountCapturePlanV7.model_validate(document, strict=True)
    _need(
        all(
            getattr(plan, name) == getattr(original, name)
            for name in type(plan).model_fields
            if name not in {"plan_id", "created_at"}
        )
    )
    return plan, started


def _verified_inventory(packet, frozen, *, plan, barrier, owned, observed_at):
    _need(
        type(packet) is capture.DemoAccountPacket
        and type(packet.plan) is capture.CurrentDemoAccountCapturePlanV7
        and packet.plan == plan
        and packet.schema_version == "ctcc.demo_current_account_capture.v7"
        and packet.barrier_completed_at == barrier
        and packet.account_complete is False
        and packet.source_authenticity_verified is False
        and packet.execution_authority is False
        and set(packet.incomplete_reasons) == _EXPECTED_GAPS
    )
    _need(
        type(owned) is collector._OwnedAccountCapture
        and type(owned.peer_certificate_sha256) is tuple
        and len(owned.peer_certificate_sha256) == len(packet.observations)
        and all(
            type(value) is str and _DIGEST.fullmatch(value) is not None
            for value in owned.peer_certificate_sha256
        )
    )
    _need(
        current_policy.V7_POLICY_SHA256 == sha(current_policy.V7_POLICY_BYTES)
        and json.loads(current_policy.V7_POLICY_BYTES)[
            "maximum_measured_receipt_age_seconds"
        ]
        == _AGE_SECONDS
        and collector.CLEANUP_SECONDS == 1
    )
    grouped = {
        stream: tuple(
            page for page in packet.observations if page.request.stream == stream
        )
        for stream in capture.V7_CURRENT_STREAMS
    }
    clocked_streams = {"account_position_risk", "balance", *_INVENTORY}
    _need(
        all(grouped.values())
        and all(pages[-1].terminal is True for pages in grouped.values())
        and all(
            row.source_times
            and all(stamp.value is not None for stamp in row.source_times)
            for stream in clocked_streams
            for page in grouped[stream]
            for row in page.rows
        )
        and all(
            not any(
                name in {"instId", "instType", "ccy"}
                for name, _ in page.request.parameters
            )
            for stream in _INVENTORY
            for page in grouped[stream]
        )
    )
    counts = tuple(
        (stream, sum(len(page.rows) for page in grouped[stream]))
        for stream in _INVENTORY
    )
    _need(len(counts) == 10 and all(type(count) is int for _, count in counts))
    config = json.loads(grouped["config_after"][0].rows[0].canonical_json)
    _need(
        config["uid"] == plan.expected_uid
        and config["mainUid"] == plan.expected_main_uid
        and config["acctLv"] == "2"
        and config["posMode"] in {"net_mode", "long_short_mode"}
    )
    cross = consistency.reconcile_recorded_account_sources(
        packet,
        expected_plan_sha256=capture.plan_sha256(plan),
        expected_packet_sha256=frozen.sha256,
    )
    _need(not cross.blocking_reasons and not cross.findings)
    key = key_policy.observe_v7_demo_api_key_policy(
        frozen.payload,
        expected_packet_sha256=frozen.sha256,
        expected_plan_sha256=capture.plan_sha256(plan),
        expected_policy_sha256=key_policy.POLICY_SHA256,
    )
    policy = json.loads(key.receipt_json)
    _need(
        policy["config_policy_consistent"] is True
        and policy["permissions_observed"] is True
        and policy["ip_binding_list_observed"] is True
        and policy["blocking_reasons"] == []
    )
    earliest_close = min(page.body_completed_at for page in packet.observations)
    expires_at = earliest_close + timedelta(
        seconds=_AGE_SECONDS - collector.CLEANUP_SECONDS
    )
    _need(
        packet.observations[0].request_started_at > barrier
        and packet.completed_at <= owned.completed_at <= observed_at < expires_at
        and packet.completed_at - packet.observations[0].request_started_at
        <= timedelta(seconds=120)
    )
    return (
        counts,
        expires_at,
        key.receipt_sha256,
        sha(canonical(cross.model_dump(mode="json"))),
    )


async def observe_fresh_current_demo_inventory_0062_v1(
    selection, *, barrier_completed_at: datetime
) -> NativeDemoCurrentInventory0062V1:
    """Read current V7 pages once from the held signed account session.

    No original B1 journal is written here. Response-close age is shortened by
    the collector's bounded close interval, so this observation does not claim
    replay-verified B1 EOF freshness or a complete account revision.
    """
    try:
        barrier = capture._utc(barrier_completed_at)
        state = selectors._record(selection)
        plan, before = _current_plan(selection, state, barrier)
        pin = capture.plan_sha256(plan)
        session = ControlledDemoAccountSession.from_pinned_read_session(
            read_session=state["read_session"],
            plan=plan,
            expected_plan_sha256=pin,
        )
        _need(session._checked_read_session(plan) is state["read_session"])
        from app.trade_qualification.account_native_clock import _checked_credential_pin

        _checked_credential_pin(session)
        owned = await collector._collect_owned_demo_account_records(
            credentials=session._credentials,
            clock=_clock,
            plan=plan,
            expected_plan_sha256=pin,
            barrier_completed_at=barrier,
            _read_session=state["read_session"],
        )
        _need(selectors._record(selection) is state)
        _need(session._checked_read_session(plan) is state["read_session"])
        _checked_credential_pin(session)
        after = native_stamp()
        validate_stamps((before, after))
        source_closed_at = utc_from_ns(after["utc_ns"])
        _need(source_closed_at >= owned.completed_at)
        frozen = capture.freeze_demo_account_packet(
            owned.packet, expected_plan_sha256=pin
        )
        packet = capture.verify_demo_account_packet(
            frozen.payload,
            expected_sha256=frozen.sha256,
            expected_plan_sha256=pin,
        )
        _need(packet == owned.packet)
        counts, expires_at, key_digest, consistency_digest = _verified_inventory(
            packet,
            frozen,
            plan=plan,
            barrier=barrier,
            owned=owned,
            observed_at=source_closed_at,
        )
        final_stamp = native_stamp()
        validate_stamps((before, after, final_stamp))
        observed_at = utc_from_ns(final_stamp["utc_ns"])
        _need(
            source_closed_at <= observed_at < expires_at
            and selectors._record(selection) is state
            and session._checked_read_session(plan) is state["read_session"]
        )
        status = (
            "OBSERVED_EXPOSURE_CURRENT_QUERIES"
            if any(count for _, count in counts)
            else "OBSERVED_EMPTY_CURRENT_QUERIES"
        )
        observation_bytes = canonical(
            {
                "schema_version": "ctcc.demo_current_inventory_restart_observation.0062.v1",
                "status": status,
                "source_policy_sha256": current_policy.V7_POLICY_SHA256,
                "api_key_policy_receipt_sha256": key_digest,
                "consistency_report_sha256": consistency_digest,
                "selector_binding_sha256": state["evidence"].binding_sha256,
                "plan_sha256": pin,
                "packet_sha256": frozen.sha256,
                "packet_record_sha256": packet.packet_sha256,
                "tls_peer_chain_sha256": sha(canonical(owned.peer_certificate_sha256)),
                "barrier_completed_at": barrier.isoformat(),
                "observed_at": observed_at.isoformat(),
                "expires_at": expires_at.isoformat(),
                "freshness_basis": "conservative_response_close_minus_bounded_cleanup",
                "counts": dict(counts),
                "account_complete": False,
                "source_authenticity_verified": False,
                "flat_start_permission": False,
                "execution_authority": False,
                "admission": "DENY",
            }
        )
        return NativeDemoCurrentInventory0062V1(
            status,
            observed_at,
            expires_at,
            counts,
            frozen.sha256,
            pin,
            sha(observation_bytes),
            observation_bytes,
            frozen.payload,
        )
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 -- no provider, credential or account details escape
        raise NativeDemoInventoryObservation0062Error(
            "db0062_current_inventory_observation_refused"
        ) from None
