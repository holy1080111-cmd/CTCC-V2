"""Observe current Demo inventory between two independent stopped ledger reads."""

import asyncio
from enum import StrEnum
from uuid import uuid4

from app.config.settings import get_settings
from app.core.native_manual_demo_lifespan_0056_v1 import (
    NativeManualDemoStartup0056Error,
    require_manual_demo_recovery_only_settings_0059_v1,
)
from app.database.repositories import (
    native_stopped_demo_local_observation_0062_v1 as local,
)
from app.demo_automation import native_server_selectors_v2 as selectors
from app.demo_automation.native_source_only_v1 import _dispose
from app.domain import native_database_profile_v1 as profiles
from app.domain.native_clock import native_stamp
from app.domain.source_primitives import canonical, sha, utc_from_ns, validate_stamps
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_evidence.native_private_root_v2 import (
    mkdir_private_evidence_child_v2,
    require_private_evidence_base_v2,
)
from app.trade_qualification import account_capture
from app.trade_qualification import (
    native_demo_inventory_observation_0062_v1 as exchange_inventory,
)
from app.trade_qualification.account_native_proof_storage import _root_context

_RECONCILIATION_LOCK = asyncio.Lock()
_RECEIPT_LIMIT = 65536
_SCHEMA = "ctcc.native_stopped_demo_current_reconciliation.v1"


class ReconciliationRefusalReason(StrEnum):
    UNAVAILABLE = "unavailable"
    BUSY = "busy"
    SETTINGS_UNCONFIRMED = "settings_unconfirmed"
    IDENTITY_UNCONFIRMED = "identity_unconfirmed"
    LOCAL_STATE_UNCONFIRMED = "local_state_unconfirmed"
    LOCAL_STATE_CHANGED = "local_state_changed"
    EXCHANGE_INVENTORY_UNCONFIRMED = "exchange_inventory_unconfirmed"
    EVIDENCE_UNCONFIRMED = "evidence_unconfirmed"


class StoppedDemoReconciliation0062Error(ValueError):
    """Safe refusal without raw positions, account identities or private errors."""

    def __init__(self, reason=ReconciliationRefusalReason.UNAVAILABLE):
        self.reason = (
            reason
            if type(reason) is ReconciliationRefusalReason
            else ReconciliationRefusalReason.UNAVAILABLE
        )
        super().__init__("stopped_demo_current_reconciliation_refused")


def _need(condition, *, reason=ReconciliationRefusalReason.UNAVAILABLE):
    if condition is not True:
        raise StoppedDemoReconciliation0062Error(reason) from None


def _publish_evidence(root, document, observed):
    originals = (
        (
            "account-packet.json",
            observed.packet_bytes,
            document["exchange_packet_sha256"],
            account_capture.MAX_PACKET_BYTES,
        ),
        (
            "exchange-observation.json",
            observed.observation_bytes,
            document["exchange_observation_sha256"],
            _RECEIPT_LIMIT,
        ),
    )
    for _, raw, digest, limit in originals:
        _need(type(raw) is bytes and 0 < len(raw) <= limit and sha(raw) == digest)
    leaf = f"stopped-demo{document['database_head']}-{uuid4().hex}"
    payload = canonical({**document, "evidence_id": leaf})
    _need(len(payload) <= _RECEIPT_LIMIT)
    with _root_context(root) as directory:
        mkdir_private_evidence_child_v2(directory, leaf)
        with directory.child(leaf) as attempt:
            _need(attempt.names() == [])
            for name, raw, _, limit in originals:
                attempt.publish(name, raw)
                _need(attempt.read(name, limit) == raw)
            attempt.publish("reconciliation.json", payload)
        with directory.child(leaf) as readback:
            _need(
                set(readback.names())
                == {
                    "account-packet.json",
                    "exchange-observation.json",
                    "reconciliation.json",
                }
                and readback.read("reconciliation.json", _RECEIPT_LIMIT) == payload
                and all(
                    readback.read(name, limit) == raw
                    for name, raw, _, limit in originals
                )
            )
    return {**document, "evidence_id": leaf, "receipt_sha256": sha(payload)}


def _local_receipt(first):
    return {
        "account_binding_sha256": first.account_binding_sha256,
        "control_revision": first.control_revision,
        "control_event_sha256": first.control_event_sha256,
        "shared_control_revision": first.shared_control_revision,
        "shared_state_sha256": first.shared_state_sha256,
        "scope_revisions": first.scope_revisions,
        "mirror_checkpoint_sha256": first.mirror_checkpoint_sha256,
        "unresolved_inventory": dict(first.inventory),
        "owner_only_tables": list(first.owner_only_tables),
        "legacy_exposure": dict(first.legacy_exposure)
        if first.legacy_exposure
        else None,
    }


async def _observe(settings, database_head):
    require_manual_demo_recovery_only_settings_0059_v1(settings)
    root = require_private_evidence_base_v2(settings.okx_demo_native_evidence_root)
    client = OkxDemoPrivateRestClient(settings=settings)
    instruments = tuple(settings.okx_demo_allowed_symbol_list)
    selection = factories = None
    try:
        with client.pinned_read_session() as lease:
            selection = await selectors._select_configured_demo_runtime_restart_identity_0062_v1(
                private_client=client, read_session=lease, instrument_ids=instruments
            )
            original = selectors._record(selection)
            factories = original["factories"]
            _need(
                profiles.head(selectors._selection_database_profile_0056(selection))
                == database_head,
                reason=ReconciliationRefusalReason.LOCAL_STATE_UNCONFIRMED,
            )
            before = await local.observe_stopped_demo_local_0062_v1(selection)
            _need(
                before.database_head == database_head
                and before.owner_only_verified is (database_head == "0063"),
                reason=ReconciliationRefusalReason.LOCAL_STATE_UNCONFIRMED,
            )
            barrier = native_stamp()
            barrier_completed = utc_from_ns(barrier["utc_ns"])
            observed = (
                await exchange_inventory.observe_fresh_current_demo_inventory_0062_v1(
                    selection, barrier_completed_at=barrier_completed
                )
            )
            after = await local.observe_stopped_demo_local_0062_v1(selection)
            checked = native_stamp()
            validate_stamps((barrier, checked))
            _need(
                before == after,
                reason=ReconciliationRefusalReason.LOCAL_STATE_CHANGED,
            )
            _need(
                type(observed) is exchange_inventory.NativeDemoCurrentInventory0062V1
                and before.observed_at <= after.observed_at
                and selectors._record(selection) is original
                and barrier_completed
                < observed.observed_at
                <= utc_from_ns(checked["utc_ns"])
                < observed.expires_at,
                reason=ReconciliationRefusalReason.EXCHANGE_INVENTORY_UNCONFIRMED,
            )
    finally:
        await _dispose(selection, factories)

    counts = dict(observed.counts)
    has_exposure = any(counts.values())
    _need(
        observed.execution_authority is observed.account_complete is False
        and observed.status
        == (
            "OBSERVED_EXPOSURE_CURRENT_QUERIES"
            if has_exposure
            else "OBSERVED_EMPTY_CURRENT_QUERIES"
        )
    )
    checkpoint = _local_receipt(before)
    document = {
        "schema_version": _SCHEMA,
        "database_head": database_head,
        "status": "CURRENT_EXPOSURE_OBSERVED"
        if has_exposure
        else "CURRENT_INVENTORY_EMPTY",
        "exchange_packet_sha256": observed.packet_sha256,
        "exchange_plan_sha256": observed.plan_sha256,
        "exchange_observation_sha256": observed.digest,
        "signed_selection_sha256": original["evidence"].binding_sha256,
        "current_inventory_row_counts": counts,
        "checked_at": utc_from_ns(checked["utc_ns"]).isoformat(),
        "exchange_observed_at": observed.observed_at.isoformat(),
        "expires_at": observed.expires_at.isoformat(),
        "local_before_at": before.observed_at.isoformat(),
        "local_after_at": after.observed_at.isoformat(),
        "local_checkpoint_sha256": sha(canonical(checkpoint)),
        "account_complete": False,
        "history_complete": False,
        "owner_only_local_tables_verified": before.owner_only_verified,
        "execution_authority": False,
    }
    try:
        result = _publish_evidence(
            root, {**document, "local_checkpoint": checkpoint}, observed
        )
    except Exception:  # noqa: BLE001 -- filesystem details remain private.
        raise StoppedDemoReconciliation0062Error(
            ReconciliationRefusalReason.EVIDENCE_UNCONFIRMED
        ) from None
    reopened = native_stamp()
    validate_stamps((checked, reopened))
    _need(
        utc_from_ns(reopened["utc_ns"]) < observed.expires_at,
        reason=ReconciliationRefusalReason.EXCHANGE_INVENTORY_UNCONFIRMED,
    )
    result.pop("local_checkpoint")
    return result


async def observe_stopped_demo_current_reconciliation_0062_v1(*, database_head):
    """One operator-requested exchange read and two independent local checks."""
    _need(database_head in ("0062", "0063"))
    _need(
        not _RECONCILIATION_LOCK.locked(),
        reason=ReconciliationRefusalReason.BUSY,
    )
    try:
        async with _RECONCILIATION_LOCK, asyncio.timeout(60):
            return await _observe(get_settings(), database_head)
    except StoppedDemoReconciliation0062Error:
        raise
    except NativeManualDemoStartup0056Error:
        raise StoppedDemoReconciliation0062Error(
            ReconciliationRefusalReason.SETTINGS_UNCONFIRMED
        ) from None
    except selectors.NativeDemoCallerReadinessErrorV2:
        raise StoppedDemoReconciliation0062Error(
            ReconciliationRefusalReason.IDENTITY_UNCONFIRMED
        ) from None
    except local.StoppedDemoLocalObservation0062Refused:
        raise StoppedDemoReconciliation0062Error(
            ReconciliationRefusalReason.LOCAL_STATE_UNCONFIRMED
        ) from None
    except exchange_inventory.NativeDemoInventoryObservation0062Error:
        raise StoppedDemoReconciliation0062Error(
            ReconciliationRefusalReason.EXCHANGE_INVENTORY_UNCONFIRMED
        ) from None
    except Exception:  # noqa: BLE001 -- source, filesystem and driver errors may be private.
        raise StoppedDemoReconciliation0062Error() from None
