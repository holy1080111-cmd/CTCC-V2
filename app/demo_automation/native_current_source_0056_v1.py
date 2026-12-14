"""Acquire one native CURRENT page chain and observe stopped Control endpoints."""

from __future__ import annotations

import asyncio
import os
import re
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from uuid import uuid4

from app.core import native_ledger_preflight_0056_v1 as ledger56
from app.core.native_locked_demo_control_0056_v1 import (
    NativeLockedDemoControl0056V1,
    read_locked_demo_control_0056_v1,
)
from app.database.repositories.public_runtime_bundle_custody import (
    RuntimeBundleCustodyRepository,
)
from app.demo_automation import native_server_selectors_v2 as selectors
from app.demo_automation.native_source_only_v1 import _dispose, _settings
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical, sha
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_evidence.native_private_root_v2 import (
    mkdir_private_evidence_child_v2,
    require_private_evidence_base_v2,
)
from app.trade_qualification import account_capture as capture
from app.trade_qualification import account_current_source_v4 as current
from app.trade_qualification import account_native_proof_storage as storage
from app.trade_qualification.account_runtime import ControlledDemoAccountSession
from app.trade_qualification.demo_control import ControlScope
from app.trade_qualification.reservations import LedgerScope

_RECEIPT = "db0056-current-source-observation.json"
_QUALIFICATION_RECEIPT = "db0056-qualification-preflight.json"
_CURRENT_RECEIPT_0058 = "db0058-current-source-observation.json"
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")


class NativeCurrentSource0056Error(ValueError):
    """Fixed failure code with no SQL, source rows, account IDs or secrets."""


@dataclass(frozen=True, slots=True)
class NativeCurrentSource0056ObservationV1:
    receipt_sha256: str
    database_head: Literal["0056", "0057", "0058"] = field(default="0056")
    admission: Literal["DENY"] = field(default="DENY", init=False)
    account_complete: Literal[False] = field(default=False, init=False)
    execution_authority: Literal[False] = field(default=False, init=False)


def _need(condition: bool, code: str) -> None:
    if condition is not True:
        raise NativeCurrentSource0056Error(code) from None


def _attempt(
    settings, *, leaf_prefix="db0056-current-", parts=("route-proof", "native-proof")
):
    base = require_private_evidence_base_v2(settings.okx_demo_native_evidence_root)
    leaf = leaf_prefix + uuid4().hex
    with storage._root_context(base) as directory:
        mkdir_private_evidence_child_v2(directory, leaf)
        with directory.child(leaf) as attempt:
            for name in parts:
                mkdir_private_evidence_child_v2(attempt, name)
    result = base / leaf
    require_private_evidence_base_v2(str(result))
    for name in parts:
        require_private_evidence_base_v2(str(result / name))
    return result


async def _observe_control(factories, scope, roles, *, profile=profiles.DB0056):
    # Never hold the UID lock over a provider request. Another process can
    # stop or disarm during collection; a changed endpoint burns this result.
    async with factories.writer_factory() as session, session.begin():
        result = await read_locked_demo_control_0056_v1(
            factories, session, scope, **profiles.arguments(profile)
        )
        _need(
            type(result) is NativeLockedDemoControl0056V1
            and result.database_head == profiles.head(profile)
            and result.control.state.scope == scope
            and result.control.state.arm_request_id is None
            and (
                profile is not profiles.DB0058
                or result.control.state.emergency_stop is True
            )
            and result.issuance_authority is result.execution_authority is False
            and result.server_incarnation_sha256 == roles.server_incarnation_sha256
            and result.role_route_sha256 == roles.role_route_sha256
            and result.writer_catalog.native_definitions_sha256
            == roles.observation.inherited_native_definitions_sha256,
            "native_current_0056_control_refused",
        )
        result.control.__post_init__()
    return result


def _readback_control(before, after):
    _need(
        before.control.state == after.control.state
        and before.control.event_sha256 == after.control.event_sha256
        and before.writer_catalog == after.writer_catalog
        and after.control.observed_at >= before.control.observed_at,
        "native_current_0056_control_changed",
    )


def _source_packet_document(operands, plan, plan_sha, *, profile=profiles.DB0056):
    _need(
        type(operands) is current.CurrentAccountOperandsV4
        and type(operands.packet) is capture.DemoAccountPacket
        and operands.packet.plan == plan
        and operands.packet.plan_sha256 == operands.reference.plan_sha256 == plan_sha
        and operands.reference.session_binding_sha256
        == sha(plan.session_binding_id.encode("ascii"))
        and operands.source_authenticity_verified is True
        and operands.durable_raw_readback_verified is True
        and operands.current_page_chains_complete is True
        and operands.account_complete is operands.execution_authority is False,
        "native_current_0056_source_readback_refused",
    )
    frozen = capture.freeze_demo_account_packet(
        operands.packet, expected_plan_sha256=plan_sha
    )
    _need(
        frozen.sha256 == operands.reference.packet_sha256,
        "native_current_0056_packet_changed",
    )
    return {
        "schema": profiles.schema(
            profile, "ctcc.demo.db0056.current_page_chain_observation.v1"
        ),
        "database_head": profiles.head(profile),
        "admission": "DENY",
        "plan_sha256": plan_sha,
        "packet_sha256": operands.reference.packet_sha256,
        "original_chain_sha256": operands.reference.head_sha256,
        "current_source_receipt_sha256": sha(operands.current_receipt_json),
        "source_custody_receipt_sha256": operands.receipt_sha256,
        "current_page_chains_complete": True,
        "account_complete": False,
        "post_g12_eligible": False,
        "execution_authority": False,
        "registration_site": "UNKNOWN",
        "order_writes": 0,
    }


def _source_document(
    operands, plan, plan_sha, before, after, *, profile=profiles.DB0056
):
    document = {
        **_source_packet_document(operands, plan, plan_sha, profile=profile),
        "control_observation_semantics": "ENDPOINTS_ONLY",
        "control_revision": after.control.state.revision,
        "control_event_sha256": after.control.event_sha256,
        "control_first_observed_at": before.control.observed_at.isoformat(),
        "control_last_observed_at": after.control.observed_at.isoformat(),
        "server_incarnation_sha256": after.server_incarnation_sha256,
        "role_route_sha256": after.role_route_sha256,
        "native_definitions_sha256": after.writer_catalog.native_definitions_sha256,
    }
    if profile is profiles.DB0058:
        _need(
            before.database_head == after.database_head == "0058"
            and before.control.state.emergency_stop is True
            and after.control.state.emergency_stop is True,
            "native_current_0058_stopped_control_required",
        )
        request_started_at = min(
            page.request_started_at for page in operands.packet.observations
        )
        first = before.control.observed_at
        last = after.control.observed_at
        _need(
            all(
                type(at) is datetime and at.utcoffset() == UTC.utcoffset(at)
                for at in (first, last)
            )
            and first < request_started_at <= operands.packet.completed_at <= last,
            "native_current_0058_source_order_invalid",
        )
        document.update(
            account_request_first_started_at=request_started_at.isoformat(),
            account_packet_completed_at=operands.packet.completed_at.isoformat(),
            emergency_stop=True,
        )
    return document


async def _observe_qualification_ledger(factories, roles, plan):
    profile = selectors._profile_for_original_roles_0056(roles)
    scope = LedgerScope(
        environment="demo",
        account_id=plan.expected_uid,
        settlement_currency=plan.settlement_currency,
    )
    async with factories.writer_factory() as session:
        transaction = await session.begin()
        try:
            observation = await ledger56.read_locked_native_ledger_preflight_0056_v1(
                factories, roles, session, scope
            )
        finally:
            await transaction.rollback()
        _need(
            type(observation) is ledger56.NativeLedgerPreflight0056V1
            and observation.database_head == profiles.head(profile)
            and observation.emergency_stop is True
            and observation.stored_arm_present is False
            and observation.execution_authority is False
            and observation.admission == "DENY",
            "native_qualification_0056_stopped_ledger_required",
        )
        return observation


def _qualification_source_document(operands, plan, plan_sha, before, after):
    _need(
        type(before) is type(after) is ledger56.NativeLedgerPreflight0056V1
        and before.database_head in ("0056", "0057", "0058")
        and before == replace(after, observed_at=before.observed_at)
        and before.emergency_stop is True
        and before.stored_arm_present is False
        and all(
            type(at) is datetime and at.utcoffset() == UTC.utcoffset(at)
            for at in (before.observed_at, after.observed_at)
        ),
        "native_qualification_0056_local_state_changed",
    )
    profile = profiles.from_head(before.database_head)
    source = _source_packet_document(
        operands, plan, plan_sha, **profiles.arguments(profile)
    )
    packet = operands.packet
    request_started_at = min(page.request_started_at for page in packet.observations)
    _need(
        before.observed_at
        < request_started_at
        <= packet.completed_at
        <= after.observed_at,
        "native_qualification_0056_source_order_invalid",
    )
    checkpoint = {
        "account_revision": before.account_revision,
        "ledger_revision": before.ledger_revision,
        "scope_state": before.scope_state,
        "unresolved_reservations": before.unresolved_reservation_count,
        "unresolved_consumed_intents": before.unresolved_consumed_intent_count,
        "control_event_sha256": before.control_event_sha256,
        "control_revision": before.control_revision,
        "server_incarnation_sha256": before.server_incarnation_sha256,
        "role_route_sha256": before.role_route_sha256,
        "native_definitions_sha256": before.native_definitions_sha256,
        "uid_ledger_checkpoint_sha256": before.uid_ledger_checkpoint_sha256,
    }
    _need(
        all(
            type(value) is str and _DIGEST.fullmatch(value) is not None
            for name, value in checkpoint.items()
            if name.endswith("_sha256")
        ),
        "native_qualification_0056_digest_refused",
    )
    return {
        **source,
        "schema": profiles.schema(
            profile, "ctcc.demo.db0056.current_qualification_preflight.v1"
        ),
        "control_observation_semantics": "ENDPOINTS_ONLY",
        "local_ledger": checkpoint,
        "local_ledger_sha256": sha(canonical(checkpoint)),
        "account_request_first_started_at": request_started_at.isoformat(),
        "account_packet_completed_at": packet.completed_at.isoformat(),
        "local_ledger_first_observed_at": before.observed_at.isoformat(),
        "local_ledger_last_observed_at": after.observed_at.isoformat(),
        "local_control_and_ledger_endpoint_fields_match": True,
        "emergency_stop": True,
        "trade_qualified": False,
    }


async def _capture(
    settings,
    instrument_id: str,
    *,
    restart_inventory=False,
    qualification_preflight=False,
    physical_0058=False,
):
    _need(
        type(restart_inventory)
        is type(qualification_preflight)
        is type(physical_0058)
        is bool
        and not (restart_inventory and qualification_preflight)
        and not (physical_0058 and (restart_inventory or qualification_preflight)),
        "native_current_0056_purpose_refused",
    )
    if restart_inventory:
        from app.demo_automation.native_restart_inventory_0056_v1 import (
            _inventory_document,
            _observe_stopped_portfolio,
        )

    selection = factories = None
    client = OkxDemoPrivateRestClient(settings=settings)
    select = (
        selectors.select_configured_demo_source_identity_0058_v1
        if physical_0058
        else selectors.select_configured_demo_source_identity_0056_v1
    )
    role_accessor = "source_roles_0058" if physical_0058 else "source_roles_0056"
    profile = profiles.DB0058 if physical_0058 else profiles.DB0056
    pin_selection = qualification_preflight or physical_0058
    try:
        with client.pinned_read_session() as lease:
            selection = await select(
                private_client=client,
                read_session=lease,
                instrument_ids=(instrument_id,),
            )
            original_selection = selectors._record(selection) if pin_selection else None
            factories = selection.factories
            roles = getattr(selection, role_accessor)
            plan = selection.current_plan
            scope = ControlScope("demo", plan.expected_uid)
            if restart_inventory:
                before, local_before = await _observe_stopped_portfolio(
                    factories,
                    scope,
                    roles,
                    plan.settlement_currency,
                    initialize_capture=True,
                )
                root = _attempt(settings, leaf_prefix="db0056-restart-inventory-")
            elif qualification_preflight:
                local_before = await _observe_qualification_ledger(
                    factories, roles, plan
                )
                root = _attempt(settings, leaf_prefix="db0056-qualification-preflight-")
            else:
                before = await _observe_control(
                    factories, scope, roles, **profiles.arguments(profile)
                )
                root = (
                    _attempt(settings, leaf_prefix="db0058-current-")
                    if physical_0058
                    else _attempt(settings)
                )
            plan_sha = capture.plan_sha256(plan)
            account = ControlledDemoAccountSession.from_pinned_read_session(
                read_session=lease, plan=plan, expected_plan_sha256=plan_sha
            )
            owned = await current.acquire_initial_demo_account_source_v4(
                account_session=account,
                private_client=client,
                session_factory=factories.writer_factory,
                private_proof_root=root / "route-proof",
                native_proof_root=root / "native-proof",
                custody_repository=RuntimeBundleCustodyRepository(
                    factories.custody_factory
                ),
            )
            try:
                if restart_inventory:
                    after, local_after = await _observe_stopped_portfolio(
                        factories, scope, roles, plan.settlement_currency
                    )
                elif qualification_preflight:
                    local_after = await _observe_qualification_ledger(
                        factories, roles, plan
                    )
                else:
                    after = await _observe_control(
                        factories, scope, roles, **profiles.arguments(profile)
                    )
                if not qualification_preflight:
                    _readback_control(before, after)
                _need(
                    (
                        not pin_selection
                        or selectors._record(selection) is original_selection
                    )
                    and selection.current_plan == plan
                    and selection.factories is factories
                    and getattr(selection, role_accessor) is roles,
                    "native_current_0056_selection_changed",
                )
                lease.verify_current()
                operands = current.consume_owned_current_demo_account_v4(owned)
            finally:
                # Errors between acquisition and consumption retire the local
                # capability while retaining its already-committed audit data.
                current._CURRENT.pop(owned, None)
            if qualification_preflight:
                document = _qualification_source_document(
                    operands, plan, plan_sha, local_before, local_after
                )
                return root, document
            document = _source_document(
                operands, plan, plan_sha, before, after, **profiles.arguments(profile)
            )
            if restart_inventory:
                document = _inventory_document(
                    document, operands, plan, local_before, local_after
                )
            return root, document
    finally:
        await _dispose(selection, factories)


def _publish(
    root: Path, document: dict, *, name: str = _RECEIPT
) -> NativeCurrentSource0056ObservationV1:
    _need(
        document.get("database_head") in ("0056", "0057", "0058"),
        "native_current_0056_head_required",
    )
    payload = canonical(document)
    with storage._root_context(root) as directory:
        directory.publish(name, payload)
        _need(
            directory.read(name, 32768) == payload,
            "native_current_0056_receipt_changed",
        )
    return NativeCurrentSource0056ObservationV1(
        sha(payload), database_head=document["database_head"]
    )


async def observe_configured_current_account_0056_v1(
    instrument_id: str,
) -> NativeCurrentSource0056ObservationV1:
    """One explicit native read. Positive result is current-data evidence only."""
    try:
        settings = _settings(instrument_id)
        require_private_evidence_base_v2(settings.okx_demo_native_evidence_root)
        # Role/catalog preflight is separately bounded by 55 seconds. The
        # signed selector and original page-chain retain their own deadlines.
        async with asyncio.timeout(120):
            root, document = await _capture(settings, instrument_id)
        _need(
            all(
                type(value) is str and _DIGEST.fullmatch(value) is not None
                for key, value in document.items()
                if key.endswith("_sha256")
            ),
            "native_current_0056_digest_refused",
        )
        return _publish(root, document)
    except (asyncio.CancelledError, NativeCurrentSource0056Error):
        raise
    except Exception:  # noqa: BLE001 -- do not expose credentials, SQL, or account IDs.
        raise NativeCurrentSource0056Error(
            "native_current_0056_observation_unavailable"
        ) from None


async def observe_configured_qualification_preflight_0056_v1(
    instrument_id: str,
) -> NativeCurrentSource0056ObservationV1:
    """Capture actual provider CURRENT with matching stopped Control and ledger."""
    try:
        settings = _settings(instrument_id)
        require_private_evidence_base_v2(settings.okx_demo_native_evidence_root)
        async with asyncio.timeout(120):
            root, document = await _capture(
                settings, instrument_id, qualification_preflight=True
            )
        return _publish(root, document, name=_QUALIFICATION_RECEIPT)
    except (asyncio.CancelledError, NativeCurrentSource0056Error):
        raise
    except Exception:  # noqa: BLE001 -- keep SQL and provider details private.
        raise NativeCurrentSource0056Error(
            "native_qualification_0056_preflight_unavailable"
        ) from None


def _installed_source_settings_0058(
    instrument_id: str,
    *,
    profile: Path,
    profile_sha256: str,
):
    from app.config.settings import get_settings
    from app.config.windows_tool_profile_0058_v1 import ENVIRONMENT_NAME, _private
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        require_manual_demo_settings_0056_v1,
    )

    _need(
        os.environ.get(ENVIRONMENT_NAME) == str(profile)
        and sha(_private(profile)) == profile_sha256,
        "native_current_0058_profile_changed",
    )
    settings = get_settings()
    require_manual_demo_settings_0056_v1(settings)
    _need(
        settings.okx_demo_credentials_configured is True
        and bool(settings.ctcc_native_pg_tls_ca_sha256)
        and settings.okx_demo_read_max_retries == 0
        and type(instrument_id) is str
        and instrument_id in settings.okx_demo_allowed_symbol_list,
        "native_current_0058_settings_refused",
    )
    require_private_evidence_base_v2(settings.okx_demo_native_evidence_root)
    return settings


async def observe_installed_current_account_0058_v1(
    instrument_id: str,
    *,
    profile: Path,
    profile_sha256: str,
) -> NativeCurrentSource0056ObservationV1:
    """Sample exact DB0058 Control around one original, durably replayed CURRENT chain."""
    try:
        settings = _installed_source_settings_0058(
            instrument_id, profile=profile, profile_sha256=profile_sha256
        )
        async with asyncio.timeout(120):
            root, document = await _capture(settings, instrument_id, physical_0058=True)
        _need(
            document.get("database_head") == "0058"
            and _installed_source_settings_0058(
                instrument_id, profile=profile, profile_sha256=profile_sha256
            )
            is settings
            and all(
                type(value) is str and _DIGEST.fullmatch(value) is not None
                for key, value in document.items()
                if key.endswith("_sha256")
            ),
            "native_current_0058_source_changed",
        )
        return _publish(root, document, name=_CURRENT_RECEIPT_0058)
    except (asyncio.CancelledError, NativeCurrentSource0056Error):
        raise
    except Exception:  # noqa: BLE001 -- keep configuration and source errors private.
        raise NativeCurrentSource0056Error(
            "native_current_0058_observation_unavailable"
        ) from None
