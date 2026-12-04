"""Live observations taken while the dedicated tool remains stopped."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from secrets import token_hex

from sqlalchemy import text

from app.config.settings import get_settings
from app.database.repositories import native_live_financial_epoch_v1 as financial
from app.database.repositories import native_live_ledger_v1 as ledger
from app.database.repositories import native_live_lifecycle_v1 as lifecycle_data
from app.database.repositories import native_live_operator_control_v1 as controls
from app.domain.native_live_legacy_safety_v1 import (
    require_legacy_live_negative_fence_v1,
)
from app.domain.source_primitives import ClockStamp, sha, utc_from_ns, validate_stamps
from app.exchange.okx import live_account_current_chain_v1 as current
from app.exchange.okx.live_read_lease_v1 import OkxLivePinnedGetClientV1
from app.okx_live import native_runtime_v1 as runtime
from app.okx_live import owned_lifecycle_v1 as lifecycle
from app.okx_live import owned_qualification_v1 as qualification
from app.okx_live import owned_risk_adapter_v1 as risk_adapter
from app.okx_live import trusted_source_bridge_v1 as source
from app.okx_live.micro_live_readonly_preflight_v1 import _both_configs, _off_settings

_CHECKS = (
    "database_roles",
    "stopped_control",
    "no_local_holds",
    "account_identity",
    "key_permissions",
    "exchange_flat",
    "fresh_account_source",
    "risk_caps",
    "dedicated_credential",
    "financial_epoch",
)
_CAPS = ("per_trade_risk_cap", "portfolio_risk_cap", "margin_cap", "micro_notional_cap")
_MAX_CURRENT_AGE_NS = 5_000_000_000

_CONTROL = text(
    "SELECT * FROM public.native_live_controls_v1 "
    "WHERE environment='live' AND account_uid=:uid"
)
_NO_NATIVE_HOLDS = text("""
SELECT NOT EXISTS (
 SELECT 1
 FROM public.native_live_reservations_v1 r
 LEFT JOIN public.native_live_intents_v1 i USING(reservation_id)
 WHERE r.environment='live' AND r.account_uid=:uid
 AND (r.state<>'reconciled'
  OR i.environment IS DISTINCT FROM r.environment
  OR i.account_uid IS DISTINCT FROM r.account_uid
  OR NOT EXISTS (
   SELECT 1 FROM public.native_live_lifecycle_proofs_v1 p
   WHERE p.reservation_id=r.reservation_id AND p.environment=r.environment
    AND p.account_uid=r.account_uid AND p.proof_sha256=r.resolution_sha256
    AND p.outcome IN ('ZERO_FILL_FLAT','RECONCILED_FLAT')
  ))
)
AND NOT EXISTS (
 SELECT 1 FROM public.native_live_intents_v1 i
 LEFT JOIN public.native_live_reservations_v1 r USING(reservation_id)
 WHERE i.environment='live' AND i.account_uid=:uid
  AND (r.environment IS DISTINCT FROM i.environment
   OR r.account_uid IS DISTINCT FROM i.account_uid)
)
AND NOT EXISTS (
 SELECT 1 FROM public.native_live_controlled_close_intents_v1 c
 LEFT JOIN public.native_live_reservations_v1 r USING(reservation_id)
 WHERE ((c.environment='live' AND c.account_uid=:uid)
  OR (r.environment='live' AND r.account_uid=:uid))
  AND (r.environment IS DISTINCT FROM c.environment
   OR r.account_uid IS DISTINCT FROM c.account_uid OR r.state IS DISTINCT FROM 'reconciled')
)
""")


def _require(condition):
    if condition is not True:
        raise ValueError("native_live_pre_arm_readback_refused")


async def _local_snapshot(cfg, uid):
    async with cfg["reconciler_factory"]() as sql, sql.begin():
        for statement in (
            "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY",
            *lifecycle_data._SETTINGS[1:],
        ):
            await sql.execute(text(statement))
        await lifecycle_data._profile(sql, cfg["reconciler_pins"])
        params = {"uid": uid}
        row = (await sql.execute(_CONTROL, params)).mappings().one_or_none()
        clear = await sql.scalar(_NO_NATIVE_HOLDS, params)
        _require(type(clear) is bool)
        try:
            await require_legacy_live_negative_fence_v1(sql)
        except ValueError as error:
            if str(error) not in (
                "native_legacy_live_execution_inflight",
                "native_legacy_live_uncertain_or_tracked_exposure",
            ):
                raise
            clear = False
        return (dict(row) if row is not None else None), clear


def _stopped(row, *, uid, main_uid, writer_oid):
    return (
        row is not None
        and (row["account_uid"], row["main_uid"], row["live_writer_oid"])
        == (uid, main_uid, writer_oid)
        and row["armed"] is False
        and row["emergency_stop"] is True
        and row["arm_id"] is None
        and row["arm_expires_at"] is None
    )


def _receipt(instrument_id, direction, checks, observed_at, *, include_financial):
    observed = all(checks[name] is True for name in _CHECKS[:-2]) and (
        not include_financial or checks["financial_epoch"] is True
    )
    return {
        "schema": "ctcc.native_live.pre_arm_preflight.v1",
        "status": "OBSERVED_STOPPED" if observed else "BLOCKED",
        "instrument_id": instrument_id,
        "direction": direction,
        "checks": checks,
        "observed_at": observed_at.isoformat(),
        "execution_authority": False,
        "order_writes": 0,
        "micro_live_ready_awaiting_operator_arm": False,
    }


@asynccontextmanager
async def _read_account(cfg, settings, origin, uid, main_uid, *, include_financial):
    barrier = qualification._stamp()
    if include_financial:
        end = utc_from_ns(barrier.utc_ns)
        plan = source.LiveSourcePlanV1(
            token_hex(16), cfg["region"], end - timedelta(days=8), end, barrier
        )
        async with source.acquire_owned_live_source_v1(
            plan, private_root=cfg["source_root"]
        ) as source_owner:
            view = source._replay_owned_live_source_v1(
                source_owner, key=source._SOURCE_KEY
            )
            _require((view["uid"], view["main_uid"]) == (uid, main_uid))
            yield view, source_owner, (barrier,)
            source._replay_owned_live_source_v1(source_owner, key=source._SOURCE_KEY)
        return

    client = OkxLivePinnedGetClientV1(settings=settings)
    with client.pinned_get_lease() as lease:
        root, attempt = cfg["source_root"], token_hex(16)
        receipt = await current.collect_live_current_account_v1(
            client, lease, private_root=root, attempt_id=attempt
        )
        lease.verify_current()
        _require(receipt["synthetic_mock"] is False)
        account, first = _both_configs(
            root, attempt, receipt, lease.binding_id, origin, uid, main_uid
        )
        _require(barrier.monotonic_ns < first.monotonic_ns)
        current_view = current.read_live_current_account_with_balance_v1(
            root, attempt_id=attempt, expected_custody_sha256=receipt["custody_sha256"]
        )
        _require(current_view.receipt == receipt)
        yield (
            {
                "account_config": account,
                "current_completed": ClockStamp.model_validate(
                    receipt["capture_completed"], strict=True
                ),
                "current_pages": source._read_original_page_bank(
                    root, attempt, receipt
                ),
                "current_readback": current_view,
            },
            None,
            (barrier, first),
        )
        lease.verify_current()


async def _observe(owner, instrument_id, direction, checks, *, include_financial):
    qualification._NATIVE_GUARD()
    cfg = runtime._replay_live_runtime_v1(owner, key=runtime._KEY)
    settings = get_settings()
    off = _off_settings(settings)
    settings_pin = qualification._settings_pin_v1(settings)
    _require(
        cfg["region"] == "global"
        and off.origin == source._ORIGINS[cfg["region"]]
        and settings.trading_mode == "live"
        and settings.okx_live_read_max_retries == 0
        and instrument_id in off.instruments
    )
    uid = settings.okx_live_expected_uid.get_secret_value()
    main_uid = settings.okx_live_expected_main_uid.get_secret_value()
    operator = controls.NativeLiveOperatorControlRepositoryV1(
        cfg["operator_factory"], cfg["operator_pins"]
    )
    operator_control = await operator.read_control_data_v1(uid)
    await ledger.NativeLiveLedgerDataRepositoryV1(
        cfg["writer_factory"], cfg["writer_pins"]
    ).preflight_data_v1()
    await financial.preflight_live_financial_collector_v1(
        factory=cfg["collector_factory"], role_pins=cfg["collector_pins"]
    )
    await lifecycle.preflight_owned_live_lifecycle_runtime_v1(owner)
    before, clear = await _local_snapshot(cfg, uid)
    control_digest = None if before is None else sha(controls._row_json(before))
    _require(
        (operator_control is None and control_digest is None)
        or (
            operator_control is not None
            and operator_control.row_sha256 == control_digest
        )
    )
    checks["database_roles"] = True
    checks["stopped_control"] = _stopped(
        before, uid=uid, main_uid=main_uid, writer_oid=cfg["writer_pins"].writer_oid
    )
    checks["no_local_holds"] = clear
    # Without a persisted row, a readonly inspection can observe the exchange;
    # a mismatched or armed row stops the operation here.
    if before is not None and checks["stopped_control"] is not True:
        return None
    if clear is not True:
        return None

    checks["fresh_account_source"] = False
    async with _read_account(
        cfg, settings, off.origin, uid, main_uid, include_financial=include_financial
    ) as (view, source_owner, starts):
        completed = view["current_completed"]
        flat = view["current_readback"].receipt[
            "no_open_positions_or_pending_orders_observed"
        ]
        _require(type(flat) is bool)
        caps_valid = None
        if (
            flat
            and view["account_config"].position_mode == "net_mode"
            and before is not None
        ):
            try:
                risk_adapter.live_instrument_data_v1(
                    view,
                    instrument_id=instrument_id,
                    direction=direction,
                    settings=settings,
                )
                caps = qualification._caps(view)
                effective = tuple(
                    min(cap, before[name])
                    for name, cap in zip(_CAPS, caps, strict=True)
                )
                caps_valid = effective[1] >= effective[0] and all(
                    cap > 0 for cap in effective
                )
            except (ArithmeticError, AttributeError, TypeError, ValueError):
                caps_valid = False
        financial_verified = None
        if include_financial and flat and before is not None:
            _require(source_owner is not None)
            try:
                financial_verified = (
                    await financial.inspect_owned_live_financial_window_v1(
                        source_owner,
                        factory=cfg["collector_factory"],
                        role_pins=cfg["collector_pins"],
                    )
                )
            except financial.LiveFinancialEpochError:
                financial_verified = False
        after, after_clear = await _local_snapshot(cfg, uid)
        same_control = before == after
        checks["stopped_control"] = checks["stopped_control"] is True and same_control
        checks["no_local_holds"] = clear and after_clear
        _require(runtime._replay_live_runtime_v1(owner, key=runtime._KEY) is cfg)
        _require(
            settings is get_settings()
            and _off_settings(settings) == off
            and qualification._settings_pin_v1(settings) == settings_pin
        )
        observed = qualification._stamp()
        validate_stamps(
            tuple(stamp.model_dump() for stamp in (*starts, completed, observed))
        )
        _require(
            0 <= observed.monotonic_ns - completed.monotonic_ns <= _MAX_CURRENT_AGE_NS
        )
        if not same_control or not after_clear:
            if flat is False:
                checks["exchange_flat"] = False
            return utc_from_ns(observed.utc_ns)
        checks["account_identity"] = True
        checks["key_permissions"] = True
        checks["exchange_flat"] = flat
        checks["fresh_account_source"] = True
        checks["risk_caps"] = caps_valid
        checks["financial_epoch"] = financial_verified
        return utc_from_ns(observed.utc_ns)


async def observe_native_live_pre_arm_v1(
    owner, *, instrument_id, direction, include_financial=False
) -> dict:
    """Bounded redacted observations. Only private source evidence is written."""
    _require(
        type(instrument_id) is str
        and instrument_id in ("BTC-USDT-SWAP", "ETH-USDT-SWAP")
        and type(direction) is str
        and direction in ("long", "short")
        and type(include_financial) is bool
    )
    checks = dict.fromkeys(_CHECKS)
    try:
        async with asyncio.timeout(60) as deadline:
            observed_at = await _observe(
                owner,
                instrument_id,
                direction,
                checks,
                include_financial=include_financial,
            )
        _require(not deadline.expired())
    except Exception:  # noqa: BLE001 - private provider, SQL and runtime errors stay redacted.
        if checks["fresh_account_source"] is not None:
            checks["fresh_account_source"] = False
            for key in (
                "stopped_control",
                "no_local_holds",
                "account_identity",
                "key_permissions",
                "exchange_flat",
                "risk_caps",
                "financial_epoch",
            ):
                if checks[key] is True:
                    checks[key] = None
        observed_at = None
    return _receipt(
        instrument_id,
        direction,
        checks,
        observed_at or datetime.now(UTC),
        include_financial=include_financial,
    )
