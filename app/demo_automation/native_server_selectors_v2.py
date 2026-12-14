"""Configured Demo identity/role selectors for the same-task native caller.

The preliminary signed config is a selector only. Formal original CURRENT
independently replays identity and all raw pages. No registered site, financial
completeness, Arm, reservation, intent or order authority is asserted here.
"""

import asyncio
import re
import ssl
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType
from weakref import WeakKeyDictionary

from sqlalchemy import text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config.settings import get_settings
from app.database.native_pg_tls_v1 import reviewed_native_pg_tls_route_v1
from app.database.repositories import public_runtime_bundle_custody as custody
from app.domain import native_database_profile_v1 as profiles
from app.domain.native_clock import native_stamp
from app.domain.source_primitives import (
    canonical,
    decode,
    sha,
    utc_from_ns,
    validate_stamps,
)
from app.exchange.okx.private_rest import (
    DemoConfigSelectorObservationV2,
    DemoPinnedReadSession,
    OkxDemoPrivateRestClient,
    prepare_demo_config_reader_v2,
)
from app.trade_qualification import account_capture as capture
from app.trade_qualification import account_history_source_v1 as history
from app.trade_qualification import account_native_proof_storage as storage
from app.trade_qualification import account_native_runtime as runtime

_SELECTIONS = WeakKeyDictionary()
_SELECTING = {}
_MAX_SELECTIONS = 16
_SOURCE_ONLY_0056 = object()
_SOURCE_ONLY_0058 = object()
_HISTORY_BOOTSTRAP_0058 = object()
_CONTROLLED_0056 = object()
_RUNTIME_CONTROLLED = object()
_RUNTIME_HISTORY = object()
_RUNTIME_RECOVERY = object()
_RUNTIME_RESTART_STOP_0059 = object()
_CONFIGURATION_RECOVERY_0061 = object()
_RUNTIME_RESTART_OBSERVE_0062 = object()
_RECOVERY_0056 = object()
_ROUTE_ARTIFACT_NAME = "configured_demo_official_route_evidence_v2.json"
_ROUTE_ARTIFACT_SHA = "426a0fe117bc756e2c8c2c850f5658134966e8be785d1f2aca46e4ed0e0d7544"
_ORIGIN = "https://openapi.okx.com"
_WS = "wss://wspap.okx.com"
_UID = re.compile(r"[1-9][0-9]{0,39}\Z", re.ASCII)


class NativeDemoCallerReadinessErrorV2(ValueError):
    """Closed code only: no DSN, UID, headers, credentials or remote message."""


def _need(value, code="native_demo_caller_not_ready"):
    if value is not True:
        raise NativeDemoCallerReadinessErrorV2(code) from None


@dataclass(frozen=True, slots=True, repr=False)
class ConfiguredDemoRouteEvidenceV2:
    scope_config: history.NativeHistoryScopeV1
    current_plan: capture.CurrentDemoAccountCapturePlanV7
    selector_json: bytes = field(repr=False)
    selector_raw_body: bytes = field(repr=False)
    route_artifact_json: bytes = field(repr=False)
    route_artifact_sha256: str
    session_binding_id: str
    configured_origin: str
    selector_started_at: datetime
    selector_received_at: datetime
    selector_started_monotonic_ns: int
    selector_received_monotonic_ns: int
    binding_sha256: str
    purpose: str = field(
        default="same_configured_official_route_authenticated_selector_v2", init=False
    )
    registered_site: None = field(default=None, init=False)
    registered_site_proven: bool = field(default=False, init=False)
    registration_claim: None = field(default=None, init=False)
    account_complete: bool = field(default=False, init=False)
    execution_authority: bool = field(default=False, init=False)


class ConfiguredDemoIdentitySelectionV2:
    __slots__ = ("__weakref__",)

    def __new__(cls):
        raise NativeDemoCallerReadinessErrorV2("native_demo_selector_not_constructible")

    @property
    def scope_config(self):
        return _record(self)["evidence"].scope_config

    @property
    def current_plan(self):
        return _record(self)["evidence"].current_plan

    @property
    def route_evidence(self):
        return _record(self)["record"].route_evidence

    @property
    def factories(self):
        return _record(self)["factories"]

    @property
    def source_roles_0056(self):
        entry = _record(self)
        _need(
            entry["purpose_0056"] is _SOURCE_ONLY_0056
            and entry["source_roles_0056"] is not None,
            "native_demo_selector_0056_source_required",
        )
        return entry["source_roles_0056"]

    @property
    def source_roles_0058(self):
        entry = _record(self)
        roles = entry["source_roles_0056"]
        _need(
            entry["purpose_0056"] is _SOURCE_ONLY_0058
            and entry["database_profile"] is profiles.DB0058
            and _profile_for_original_roles_0056(roles) is profiles.DB0058,
            "native_demo_selector_0058_source_required",
        )
        return roles

    def close(self):
        _need(type(self) is ConfiguredDemoIdentitySelectionV2)
        _SELECTIONS.pop(self, None)

    def __copy__(self):
        raise NativeDemoCallerReadinessErrorV2("native_demo_selector_not_transferable")

    def __deepcopy__(self, memo):
        raise NativeDemoCallerReadinessErrorV2("native_demo_selector_not_transferable")

    def __reduce_ex__(self, protocol):
        raise NativeDemoCallerReadinessErrorV2("native_demo_selector_not_transferable")


def _route_artifact():
    root = Path(__file__).parent
    _need(root.is_absolute(), "native_demo_route_artifact_unavailable")
    with storage._root_context(root) as directory:
        raw = directory.read(_ROUTE_ARTIFACT_NAME, 65536)
    _need(
        type(raw) is bytes
        and 0 < len(raw) <= 65536
        and sha(raw) == _ROUTE_ARTIFACT_SHA,
        "native_demo_route_artifact_changed",
    )
    value = decode(raw, 65536)
    _need(
        type(value) is dict
        and value["schema"] == "ctcc.root.configured_demo_route_evidence.v2"
        and value["environment"] == "demo"
        and value["configured_rest_origin"] == _ORIGIN
        and value["configured_public_ws_origin"] == _WS
        and value["registered_site"] is None
        and value["registered_site_proven"] is False
        and value["registration_claim"] is None
        and value["historical_diagnostic_can_grant_permission"] is False
        and value["fresh_same_configured_client_signed_GET_selector_required"] is True
        and value["formal_full_raw_native_CURRENT_independent_identity_replay_required"]
        is True
        and value["no_automatic_region_fallback"] is True
        and value["account_complete"] is False
        and value["execution_authority"] is False,
        "native_demo_route_purpose_invalid",
    )
    return raw


def _configured_inputs(private_client, read_session, instruments):
    settings = get_settings()
    _need(
        type(private_client) is OkxDemoPrivateRestClient
        and type(read_session) is DemoPinnedReadSession
        and private_client.settings is settings
        and read_session._owner is private_client
        and read_session._settings is settings
        and private_client._external_client is None
        and private_client._clock_injected is False,
        "native_demo_original_configured_client_required",
    )
    read_session.verify_current()
    _need(
        settings.environment != "test"
        and settings.okx_demo_enabled is True
        and read_session._origin == _ORIGIN
        and settings.okx_demo_rest_base_url == _ORIGIN
        and read_session._read_max_retries == 0,
        "native_demo_configured_route_or_retries_invalid",
    )
    _need(
        type(instruments) is tuple
        and 0 < len(instruments) <= 20
        and all(
            type(item) is str and item in settings.okx_demo_allowed_symbol_list
            for item in instruments
        )
        and len(set(instruments)) == len(instruments),
        "native_demo_configured_instruments_invalid",
    )
    return settings


def _require_recovery_only_policy_0059(settings):
    from app.core.native_manual_demo_lifespan_0056_v1 import (
        NativeManualDemoStartup0056Error,
        require_manual_demo_recovery_only_settings_0059_v1,
    )

    try:
        require_manual_demo_recovery_only_settings_0059_v1(settings)
    except NativeManualDemoStartup0056Error:
        _need(False, "native_demo_successor_recovery_only")


def _record(selection):
    state = (
        _SELECTIONS.get(selection)
        if type(selection) is ConfiguredDemoIdentitySelectionV2
        else None
    )
    _need(
        type(state) is dict
        and state["task"] is asyncio.current_task()
        and state["loop"] is asyncio.get_running_loop(),
        "native_demo_selector_origin_changed",
    )
    _need(
        _configured_inputs(
            state["private_client"], state["read_session"], state["instruments"]
        )
        is state["settings"],
        "native_demo_selector_settings_changed",
    )
    _need(
        _server_settings_pin(state["settings"]) == state["server_settings_pin"],
        "native_demo_selector_server_database_settings_changed",
    )
    profile = state.get("database_profile")
    _need(
        state["purpose_0056"] not in (_SOURCE_ONLY_0058, _HISTORY_BOOTSTRAP_0058)
        or profile is profiles.DB0058,
        "native_demo_selector_0058_database_profile_refused",
    )
    _need(
        (profile is profiles.DB0061)
        == (state["purpose_0056"] is _CONFIGURATION_RECOVERY_0061),
        "native_demo_configuration_recovery_profile_refused",
    )
    _need(
        (profile in (profiles.DB0062, profiles.DB0063))
        == (state["purpose_0056"] is _RUNTIME_RESTART_OBSERVE_0062),
        "native_demo_restart_observation_profile_refused",
    )
    if profile in (profiles.DB0059, profiles.DB0061, profiles.DB0062, profiles.DB0063):
        _require_recovery_only_policy_0059(state["settings"])
    _need(
        _route_artifact() == state["evidence"].route_artifact_json,
        "native_demo_route_artifact_changed",
    )
    stamp = native_stamp()
    validate_stamps((state["received_stamp"], stamp))
    _need(
        stamp["monotonic_ns"] < state["deadline_ns"]
        and utc_from_ns(stamp["utc_ns"]) < state["deadline_utc"],
        "native_demo_selector_expired",
    )
    _need(
        history._factory_pin(state["factories"].custody_factory)
        == state["factory_pins"][0]
        and history._factory_pin(state["factories"].frame_reader_factory)
        == state["factory_pins"][1]
        and state["record"].custody_factory is state["factories"].custody_factory
        and state["record"].raw_reader_factory
        is state["factories"].frame_reader_factory
        and state["record"].writer_factory is state["factories"].writer_factory,
        "native_demo_selector_factories_changed",
    )
    _need(
        capture.plan_sha256(state["evidence"].current_plan) == state["plan_sha256"],
        "native_demo_selector_plan_changed",
    )
    return state


def _server_settings_pin(settings):
    custody_url = settings.okx_demo_native_custody_database_url.get_secret_value()
    reader_url = settings.okx_demo_native_frame_reader_database_url.get_secret_value()
    ca_file = settings.ctcc_native_pg_tls_ca_file
    ca_sha256 = settings.ctcc_native_pg_tls_ca_sha256
    _need(
        all(
            type(value) is str and 0 < len(value) <= 8192
            for value in (settings.database_url, custody_url, reader_url)
        )
        and type(ca_file) is str
        and len(ca_file) <= 4096
        and type(ca_sha256) is str
        and (not ca_sha256 or re.fullmatch(r"[0-9a-f]{64}", ca_sha256) is not None),
        "native_demo_restricted_database_settings_missing",
    )
    # Private in-memory pin only; never returned through evidence or reports.
    return sha(
        canonical([settings.database_url, custody_url, reader_url, ca_file, ca_sha256])
    )


def _parse_selector_rows_v2(rows):
    _need(
        type(rows) is list and len(rows) == 1 and type(rows[0]) is dict,
        "native_demo_selector_config_cardinality",
    )
    row = rows[0]
    uid, main_uid = row.get("uid"), row.get("mainUid")
    _need(
        type(uid) is str
        and _UID.fullmatch(uid) is not None
        and type(main_uid) is str
        and _UID.fullmatch(main_uid) is not None,
        "native_demo_selector_exact_identity_missing",
    )
    parsed = canonical(rows)
    _need(len(parsed) <= 65536, "native_demo_selector_response_bound")
    return uid, main_uid, parsed


async def select_configured_demo_identity_v2(
    *,
    private_client,
    read_session,
    instrument_ids,
    retain_read_transport=False,
    source_only_role_preflight=False,
    _source_use=None,
):
    """One real configured signed GET; no HTTP UID/mainUID/route proof input."""
    token = object()
    factories = result = None
    returned = False
    try:
        _need(
            len(_SELECTIONS) + len(_SELECTING) < _MAX_SELECTIONS,
            "native_demo_selector_capacity",
        )
        _SELECTING[token] = asyncio.current_task()
        _need(type(retain_read_transport) is bool)
        _need(type(source_only_role_preflight) is bool)
        _need(
            _source_use is None
            or (
                any(
                    _source_use is purpose
                    for purpose in (
                        _SOURCE_ONLY_0056,
                        _SOURCE_ONLY_0058,
                        _HISTORY_BOOTSTRAP_0058,
                        _CONTROLLED_0056,
                        _RUNTIME_CONTROLLED,
                        _RUNTIME_HISTORY,
                        _RUNTIME_RECOVERY,
                        _RUNTIME_RESTART_STOP_0059,
                        _CONFIGURATION_RECOVERY_0061,
                        _RUNTIME_RESTART_OBSERVE_0062,
                    )
                )
                and not source_only_role_preflight
                and (not retain_read_transport or _source_use is _RUNTIME_RECOVERY)
            )
        )
        settings = _configured_inputs(private_client, read_session, instrument_ids)
        server_pin = _server_settings_pin(settings)
        artifact = _route_artifact()
        factories = select_configured_native_demo_factories_v2()
        database_profile = profiles.DB0056
        if _source_use in (_SOURCE_ONLY_0058, _HISTORY_BOOTSTRAP_0058):
            head = await _observe_runtime_database_head_v2(factories)
            _need(head == "0058", "native_demo_selector_0058_database_profile_refused")
            database_profile = profiles.DB0058
        if _source_use is _CONFIGURATION_RECOVERY_0061:
            _require_recovery_only_policy_0059(settings)
            head = await _observe_runtime_database_head_v2(
                factories, configuration_recovery=True
            )
            _need(head == "0061", "native_demo_configuration_recovery_profile_refused")
            database_profile = profiles.DB0061
        if _source_use is _RUNTIME_RESTART_OBSERVE_0062:
            _require_recovery_only_policy_0059(settings)
            head = await _observe_runtime_database_head_v2(
                factories, post_configuration_0062=True
            )
            _need(
                head in ("0062", "0063"),
                "native_demo_restart_observation_profile_refused",
            )
            database_profile = profiles.from_head(head)
        if any(
            _source_use is purpose
            for purpose in (
                _RUNTIME_CONTROLLED,
                _RUNTIME_HISTORY,
                _RUNTIME_RECOVERY,
                _RUNTIME_RESTART_STOP_0059,
            )
        ):
            head = await _observe_runtime_database_head_v2(factories)
            _need(
                head != "0059"
                or _source_use
                in (
                    _RUNTIME_HISTORY,
                    _RUNTIME_RECOVERY,
                    _RUNTIME_RESTART_STOP_0059,
                ),
                "native_demo_successor_recovery_only",
            )
            if _source_use is _RUNTIME_RESTART_STOP_0059:
                _need(head == "0059", "native_demo_restart_stop_profile_refused")
            if head in ("0056", "0057", "0058", "0059"):
                database_profile = profiles.from_head(head)
                if _source_use is not _RUNTIME_RESTART_STOP_0059:
                    _source_use = (
                        _RECOVERY_0056
                        if _source_use is _RUNTIME_RECOVERY
                        else _CONTROLLED_0056
                        if _source_use is _RUNTIME_CONTROLLED
                        else _SOURCE_ONLY_0056
                    )
            else:
                _source_use = None
                source_only_role_preflight = True
        source_roles_0056 = None
        if _source_use is not None:
            source_roles_0056 = await _source_roles_before_get_0056(
                factories, **profiles.arguments(database_profile)
            )
            if _source_use in (_SOURCE_ONLY_0058, _HISTORY_BOOTSTRAP_0058):
                _need(
                    _profile_for_original_roles_0056(source_roles_0056)
                    is profiles.DB0058,
                    "native_demo_selector_0058_role_preflight_refused",
                )
            _need(
                _configured_inputs(private_client, read_session, instrument_ids)
                is settings
                and _server_settings_pin(settings) == server_pin,
                "native_demo_selector_0056_settings_changed_before_get",
            )
        if source_only_role_preflight:
            # This opt-in source diagnostic proves the actual selector-owned
            # factory set before its first signed GET. Existing callers keep
            # their original behavior and receipts.
            from app.core.native_role_preflight_v1 import (
                verify_selected_native_roles_v1,
            )

            async with asyncio.timeout(45):
                roles = await verify_selected_native_roles_v1(factories)
            _need(
                type(roles) is dict
                and roles.get("database_head") == "0055"
                and roles.get("account_complete") is False
                and roles.get("execution_authority") is False,
                "native_demo_source_only_pre_get_role_preflight_failed",
            )
        _need(
            _configured_inputs(private_client, read_session, instrument_ids) is settings
            and _server_settings_pin(settings) == server_pin,
            "native_demo_selector_settings_changed_before_get",
        )
        if database_profile in (
            profiles.DB0059,
            profiles.DB0061,
            profiles.DB0062,
            profiles.DB0063,
        ):
            _require_recovery_only_policy_0059(settings)
        prepare_demo_config_reader_v2()
        before = native_stamp()
        async with asyncio.timeout(5):
            if retain_read_transport:
                observation = await private_client.account_config_selector_v2(
                    retain_network=True
                )
            else:
                observation = await private_client.account_config_selector_v2()
        after = native_stamp()
        validate_stamps((before, after))
        _need(
            _configured_inputs(private_client, read_session, instrument_ids)
            is settings,
            "native_demo_selector_settings_changed",
        )
        _need(
            _server_settings_pin(settings) == server_pin,
            "native_demo_selector_server_database_settings_changed",
        )
        _need(
            type(observation) is DemoConfigSelectorObservationV2
            and type(observation.data) is tuple
            and type(observation.raw_body) is bytes
            and 0 < len(observation.raw_body) <= 65536
            and type(observation.request_signature) is str
            and re.fullmatch(r"[A-Za-z0-9+/]{43}=", observation.request_signature)
            is not None,
            "native_demo_selector_original_observation_required",
        )
        uid, main_uid, parsed = _parse_selector_rows_v2(list(observation.data))
        scope = history.NativeHistoryScopeV1(
            uid, main_uid, _ROUTE_ARTIFACT_SHA, instrument_ids
        )
        at = utc_from_ns(after["utc_ns"])
        end = at.replace(microsecond=(at.microsecond // 1000) * 1000)
        plan = capture.CurrentDemoAccountCapturePlanV7(
            contract_version="ctcc.demo_current_account_plan.v7",
            plan_id=(
                "configured-current55-"
                if source_roles_0056 is None
                else "configured-current" + profiles.head(database_profile)[-2:] + "-"
            )
            + uuid.uuid4().hex,
            created_at=at,
            expected_uid=uid,
            expected_main_uid=main_uid,
            session_binding_id=read_session.binding_id,
            settlement_currency="USDT",
            leverage_instrument_ids=instrument_ids,
            history_start=end - timedelta(days=7),
            history_end=end,
            registration_region="global",
            origin=_ORIGIN,
            registration_evidence_sha256=_ROUTE_ARTIFACT_SHA,
        )
        binding = sha(
            canonical(
                {
                    "purpose": (
                        "configured_demo_controlled_account_selector_0056"
                        if _source_use is _CONTROLLED_0056
                        else "configured_demo_recovery_data_selector_0056"
                        if _source_use is _RECOVERY_0056
                        else "configured_demo_restart_stop_selector_0059"
                        if _source_use is _RUNTIME_RESTART_STOP_0059
                        else "configured_demo_configuration_recovery_selector_0061"
                        if _source_use is _CONFIGURATION_RECOVERY_0061
                        else f"configured_demo_restart_observation_selector_{profiles.head(database_profile)}"
                        if _source_use is _RUNTIME_RESTART_OBSERVE_0062
                        else "configured_demo_current_source_selector_0058"
                        if _source_use is _SOURCE_ONLY_0058
                        else "configured_demo_history_bootstrap_selector_0058"
                        if _source_use is _HISTORY_BOOTSTRAP_0058
                        else "configured_demo_route_selector_v2"
                    ),
                    "route_artifact_sha256": _ROUTE_ARTIFACT_SHA,
                    "parsed_selector_sha256": sha(parsed),
                    "raw_selector_sha256": sha(observation.raw_body),
                    "uid_sha256": sha(uid.encode("ascii")),
                    "main_uid_sha256": sha(main_uid.encode("ascii")),
                    "session_binding_id": read_session.binding_id,
                    "origin": _ORIGIN,
                    "scope_sha256": sha(
                        canonical(
                            {
                                "uid": uid,
                                "main_uid": main_uid,
                                "instruments": list(instrument_ids),
                            }
                        )
                    ),
                    "plan_sha256": capture.plan_sha256(plan),
                    "registered_site_proven": False,
                }
            )
        )
        evidence = ConfiguredDemoRouteEvidenceV2(
            scope,
            plan,
            parsed,
            observation.raw_body,
            artifact,
            _ROUTE_ARTIFACT_SHA,
            read_session.binding_id,
            _ORIGIN,
            utc_from_ns(before["utc_ns"]),
            at,
            before["monotonic_ns"],
            after["monotonic_ns"],
            binding,
        )
        record = ConfiguredDemoIdentityRecordV2(
            read_session,
            private_client,
            plan,
            scope,
            factories.custody_factory,
            factories.frame_reader_factory,
            factories.writer_factory,
            evidence,
        )
        result = object.__new__(ConfiguredDemoIdentitySelectionV2)
        _SELECTIONS[result] = {
            "task": asyncio.current_task(),
            "loop": asyncio.get_running_loop(),
            "private_client": private_client,
            "read_session": read_session,
            "settings": settings,
            "server_settings_pin": server_pin,
            "instruments": instrument_ids,
            "evidence": evidence,
            "record": record,
            "selector_signature": observation.request_signature,
            "factories": factories,
            "source_roles_0056": source_roles_0056,
            "purpose_0056": _source_use,
            "database_profile": None if source_roles_0056 is None else database_profile,
            "factory_pins": (
                history._factory_pin(factories.custody_factory),
                history._factory_pin(factories.frame_reader_factory),
            ),
            "plan_sha256": capture.plan_sha256(plan),
            "received_stamp": after,
            "deadline_ns": after["monotonic_ns"]
            + plan.max_batch_seconds * 1_000_000_000,
            "deadline_utc": at + timedelta(seconds=plan.max_batch_seconds),
        }
        _SELECTING.pop(token)
        _record(result)
        returned = True
        return result
    except asyncio.CancelledError:
        raise asyncio.CancelledError() from None
    except NativeDemoCallerReadinessErrorV2:
        raise
    except Exception:  # noqa: BLE001 -- remote messages, UID, credentials and source errors remain private.
        raise NativeDemoCallerReadinessErrorV2(
            "native_demo_identity_selector_failed"
        ) from None
    finally:
        _SELECTING.pop(token, None)
        if not returned:
            if result is not None:
                _SELECTIONS.pop(result, None)
            if factories is not None:
                await _dispose_failed_selection_factories_v2(factories)


async def _source_roles_before_get_0056(factories, *, profile=profiles.DB0056):
    from app.core.native_role_witness_0056_v1 import (
        RestrictedNativeRoles0056WitnessV1,
        observe_restricted_native_roles_0056_witness_v1,
    )

    profiles.checked(profile)
    roles = await observe_restricted_native_roles_0056_witness_v1(
        factories,
        source=Path(__file__).resolve().parents[2],
        **profiles.arguments(profile),
    )
    _need(
        type(roles) is RestrictedNativeRoles0056WitnessV1
        and roles.observation.database_head == profiles.head(profile)
        and roles.observation.admission == "DENY"
        and roles.startup_admission is roles.execution_authority is False,
        "native_demo_selector_0056_role_preflight_refused",
    )
    return roles


async def _observe_runtime_database_head_v2(
    factories,
    *,
    configuration_recovery=False,
    post_configuration_0062=False,
    manual_startup=False,
):
    """Choose a strict verifier from actual SQL; this DATA grants no authority."""
    _need(type(factories) is ConfiguredNativeDemoFactoriesV2)
    _need(
        type(configuration_recovery) is bool
        and type(post_configuration_0062) is bool
        and type(manual_startup) is bool
        and sum((configuration_recovery, post_configuration_0062, manual_startup)) <= 1
    )
    permitted_heads = (
        ("0061",)
        if configuration_recovery
        else ("0062", "0063")
        if post_configuration_0062
        else ("0055", "0056", "0057", "0058", "0059", "0062", "0063")
        if manual_startup
        else ("0055", "0056", "0057", "0058", "0059")
    )
    writer = factories.writer_factory
    _need(runtime._configured_factory(writer))
    pin = history._factory_pin(writer)
    async with asyncio.timeout(5), writer() as session, session.begin():
        await session.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        )
        rows = (
            (
                await session.execute(
                    text("SELECT version_num FROM public.alembic_version")
                )
            )
            .scalars()
            .all()
        )
        _need(
            len(rows) == 1
            and type(rows[0]) is str
            and rows[0] in permitted_heads
            and history._factory_pin(writer) == pin,
            "native_demo_runtime_database_profile_refused",
        )
    return rows[0]


async def _select_configured_demo_runtime_identity_v2(
    *, private_client, read_session, instrument_ids, history_only=False
):
    """Select the exact original role profile before any signed account GET."""
    _need(type(history_only) is bool)
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_RUNTIME_HISTORY if history_only else _RUNTIME_CONTROLLED,
    )


async def _select_configured_demo_runtime_recovery_identity_v2(
    *, private_client, read_session, instrument_ids
):
    """Own one retained initial GET for recovery DATA, with no Arm purpose."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        retain_read_transport=True,
        _source_use=_RUNTIME_RECOVERY,
    )


async def _select_configured_demo_runtime_restart_identity_0059_v1(
    *, private_client, read_session, instrument_ids
):
    """Read signed identity for the DB0059 Stop only."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_RUNTIME_RESTART_STOP_0059,
    )


async def _select_configured_demo_runtime_restart_identity_0062_v1(
    *, private_client, read_session, instrument_ids
):
    """Hold one signed account identity for supported stopped successors."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_RUNTIME_RESTART_OBSERVE_0062,
    )


async def select_demo_configuration_recovery_0061_v1(
    *, private_client, read_session, instrument_ids
):
    """Own a fresh signed account identity for the stopped configuration ledger."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_CONFIGURATION_RECOVERY_0061,
    )


def _runtime_selection_database_head_v2(selection, *, history_only=False):
    """Read the original same-task registered purpose, never a success flag."""
    from app.core.native_role_witness_0056_v1 import RestrictedNativeRoles0056WitnessV1

    _need(type(history_only) is bool)
    entry = _record(selection)
    roles = entry["source_roles_0056"]
    if roles is None:
        _need(entry["purpose_0056"] is None)
        return "0055"
    _need(
        entry["purpose_0056"]
        is (_SOURCE_ONLY_0056 if history_only else _CONTROLLED_0056)
        and type(roles) is RestrictedNativeRoles0056WitnessV1
        and _selection_database_profile_0056(selection)
        is _profile_for_original_roles_0056(roles)
        and roles.startup_admission is roles.execution_authority is False,
        "native_demo_runtime_selector_purpose_refused",
    )
    return profiles.head(_selection_database_profile_0056(selection))


def _profile_for_original_roles_0056(roles):
    """Closed DATA dispatch only; an actual held catalog must still replay it."""
    from app.core.native_role_witness_0056_v1 import (
        RestrictedNativeRoles0056WitnessV1,
        old,
    )

    _need(
        type(roles) is RestrictedNativeRoles0056WitnessV1
        and type(roles.observation) is old.RestrictedNativeRoles0056ObservationV1
        and roles.observation.database_head
        in ("0056", "0057", "0058", "0059", "0061", "0062", "0063"),
        "native_demo_selector_database_profile_refused",
    )
    profile = profiles.from_head(roles.observation.database_head)
    _need(
        roles.schema
        == profiles.schema(
            profile, "ctcc.native_only.restricted0056_runtime_witness.v1"
        )
        and roles.observation.schema
        == profiles.schema(
            profile, "ctcc.native_only.restricted0056_role_observation.v1"
        )
        and roles.observation.admission == "DENY"
        and roles.startup_admission is roles.execution_authority is False,
        "native_demo_selector_database_profile_refused",
    )
    return profile


def _selection_database_profile_0056(selection):
    """Read the original selected profile; DATA/recovery purposes remain separate."""
    entry = _record(selection)
    observed = _profile_for_original_roles_0056(entry["source_roles_0056"])
    _need(
        entry["database_profile"] is observed,
        "native_demo_selector_database_profile_changed",
    )
    return observed


async def select_configured_demo_source_identity_0056_v1(
    *, private_client, read_session, instrument_ids
):
    """Check the exact selected DB0056 factories before the first signed GET."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_SOURCE_ONLY_0056,
    )


async def select_configured_demo_source_identity_0058_v1(
    *, private_client, read_session, instrument_ids
):
    """Select a read-only CURRENT source on physical DB0058."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_SOURCE_ONLY_0058,
    )


async def select_configured_demo_history_identity_0058_v1(
    *, private_client, read_session, instrument_ids
):
    """Select the exact physical DB0058 and signed identity for history genesis."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_HISTORY_BOOTSTRAP_0058,
    )


def _history_bootstrap_roles_0058(selection):
    entry = _record(selection)
    roles = entry["source_roles_0056"]
    _need(
        entry["purpose_0056"] is _HISTORY_BOOTSTRAP_0058
        and entry["database_profile"] is profiles.DB0058
        and _profile_for_original_roles_0056(roles) is profiles.DB0058,
        "native_demo_selector_0058_history_bootstrap_required",
    )
    return roles


async def _select_configured_demo_controlled_identity_0056(
    *, private_client, read_session, instrument_ids
):
    """Pin the configured DB0056 roles and signed account for Control preparation."""
    return await select_configured_demo_identity_v2(
        private_client=private_client,
        read_session=read_session,
        instrument_ids=instrument_ids,
        _source_use=_CONTROLLED_0056,
    )


def _controlled_identity_0056(selection):
    """Return the original Control selector record within its same-task lease."""
    from app.core.native_role_witness_0056_v1 import RestrictedNativeRoles0056WitnessV1

    entry = _record(selection)
    _need(
        entry["purpose_0056"] is _CONTROLLED_0056
        and type(entry["source_roles_0056"]) is RestrictedNativeRoles0056WitnessV1
        and _selection_database_profile_0056(selection)
        is _profile_for_original_roles_0056(entry["source_roles_0056"])
        and entry["source_roles_0056"].execution_authority is False,
        "native_demo_selector_0056_controlled_identity_required",
    )
    return entry["record"], entry["factories"], entry["source_roles_0056"]


def _replay_configured_demo_recovery_identity_v2(selection, *, key):
    """Give the genuine recovery DATA owner its original selected role profile."""
    source = sys.modules.get(
        "app.trade_qualification.native_controlled_account_source_v6"
    )
    _need(
        type(source) is ModuleType
        and type(vars(source).get("_SOURCE_KEY_V6")) is object
        and key is vars(source)["_SOURCE_KEY_V6"],
        "native_demo_recovery_selector_key_required",
    )
    entry = _record(selection)
    roles = entry["source_roles_0056"]
    if roles is not None:
        from app.core.native_role_witness_0056_v1 import (
            RestrictedNativeRoles0056WitnessV1,
        )

        _need(
            any(
                entry["purpose_0056"] is purpose
                for purpose in (_CONTROLLED_0056, _RECOVERY_0056)
            )
            and type(roles) is RestrictedNativeRoles0056WitnessV1
            and _selection_database_profile_0056(selection)
            is _profile_for_original_roles_0056(roles)
            and (
                roles.observation.database_head != "0059"
                or entry["purpose_0056"] is _RECOVERY_0056
            )
            and roles.startup_admission is roles.execution_authority is False,
            "native_demo_runtime_selector_purpose_refused",
        )
        return entry["record"], (entry["factories"], roles)
    _need(entry["source_roles_0056"] is entry["purpose_0056"] is None)
    return entry["record"], None


async def _dispose_failed_selection_factories_v2(factories):
    """Failed signed GETs cannot leave a hidden restricted engine behind."""
    pending = asyncio.gather(
        factories.frame_reader_engine.dispose(),
        factories.custody_engine.dispose(),
        return_exceptions=True,
    )
    try:
        async with asyncio.timeout(5):
            results = await asyncio.shield(pending)
    except asyncio.CancelledError:
        try:
            async with asyncio.timeout(5):
                await asyncio.shield(pending)
        except BaseException:  # noqa: BLE001 -- cancellation remains authoritative
            pending.cancel()
        raise asyncio.CancelledError() from None
    except Exception:  # noqa: BLE001 -- no DSN or transport detail escapes
        pending.cancel()
        raise NativeDemoCallerReadinessErrorV2(
            "native_demo_selector_cleanup_uncertain"
        ) from None
    if any(isinstance(item, BaseException) for item in results):
        raise NativeDemoCallerReadinessErrorV2(
            "native_demo_selector_cleanup_uncertain"
        ) from None


def _replay_configured_demo_identity_selection_v2(selection, *, key):
    """Only the original configured Control owner consumes the genuine record."""
    owner_module = sys.modules.get(
        "app.trade_qualification.native_demo_control_owner_v2"
    )
    _need(type(owner_module) is ModuleType, "native_demo_selector_source_key_required")
    original_key = vars(owner_module).get("_SOURCE_KEY")
    _need(
        type(original_key) is object and key is original_key,
        "native_demo_selector_source_key_required",
    )
    state = _record(selection)
    _need(
        state["source_roles_0056"] is None,
        "native_demo_selector_0056_source_has_no_control_authority",
    )
    return state["record"]


@dataclass(frozen=True, slots=True, repr=False)
class ConfiguredDemoIdentityRecordV2:
    read_session: DemoPinnedReadSession = field(repr=False)
    private_client: OkxDemoPrivateRestClient = field(repr=False)
    current_plan: capture.CurrentDemoAccountCapturePlanV7
    scope_config: history.NativeHistoryScopeV1
    custody_factory: object = field(repr=False)
    raw_reader_factory: object = field(repr=False)
    writer_factory: object = field(repr=False)
    route_evidence: ConfiguredDemoRouteEvidenceV2


@dataclass(frozen=True, slots=True, repr=False)
class ConfiguredNativeDemoFactoriesV2:
    writer_factory: object
    custody_factory: object
    frame_reader_factory: object
    custody_engine: object = field(repr=False)
    frame_reader_engine: object = field(repr=False)


def _database_route(url):
    _need(
        type(url) is URL
        and url.drivername == "postgresql+asyncpg"
        and type(url.username) is str
        and len(url.username) > 0
        and type(url.host) is str
        and len(url.host) > 0
        and type(url.database) is str
        and len(url.database) > 0
        and not url.query,
        "native_demo_restricted_database_route_invalid",
    )
    _need(
        url.port is None or (type(url.port) is int and 1 <= url.port <= 65535),
        "native_demo_restricted_database_route_invalid",
    )
    return (
        url.drivername,
        url.host,
        5432 if url.port is None else url.port,
        url.database,
    )


def select_configured_native_demo_factories_v2():
    """Actual server-private DSNs only; native consumers verify real role/ACL."""
    try:
        from app.database.session import (
            AsyncSessionFactory,
            native_pg_tls_context,
            native_pg_tls_settings_pin,
        )
        from app.database.session import (
            settings as configured_session_settings,
        )

        settings = get_settings()
        _need(
            settings is configured_session_settings
            and (
                settings.database_url,
                settings.ctcc_native_pg_tls_ca_file,
                settings.ctcc_native_pg_tls_ca_sha256,
            )
            == native_pg_tls_settings_pin,
            "native_demo_restricted_tls_settings_changed",
        )
        _need(
            runtime._configured_factory(AsyncSessionFactory),
            "native_demo_configured_writer_factory_required",
        )
        custody_raw = settings.okx_demo_native_custody_database_url.get_secret_value()
        reader_raw = (
            settings.okx_demo_native_frame_reader_database_url.get_secret_value()
        )
        _need(
            type(custody_raw) is str
            and len(custody_raw) > 0
            and type(reader_raw) is str
            and len(reader_raw) > 0,
            "native_demo_restricted_database_settings_missing",
        )
        writer_engine = AsyncSessionFactory.kw["bind"]
        writer_url = writer_engine.url
        if native_pg_tls_context is None:
            custody_url, reader_url = make_url(custody_raw), make_url(reader_raw)
        else:
            _need(
                type(native_pg_tls_context) is ssl.SSLContext
                and native_pg_tls_context.check_hostname is True
                and native_pg_tls_context.verify_mode == ssl.CERT_REQUIRED
                and native_pg_tls_context.minimum_version >= ssl.TLSVersion.TLSv1_2
                and native_pg_tls_context.keylog_filename is None
                and native_pg_tls_context._msg_callback is None
                and native_pg_tls_context.sni_callback is None
                and custody._closure(writer_engine.sync_engine.pool._creator)
                .get("cparams", {})
                .get("ssl")
                is native_pg_tls_context,
                "native_demo_restricted_tls_context_invalid",
            )
            custody_url, reader_url = (
                reviewed_native_pg_tls_route_v1(custody_raw),
                reviewed_native_pg_tls_route_v1(reader_raw),
            )
        _need(
            _database_route(writer_url)
            == _database_route(custody_url)
            == _database_route(reader_url)
            and len({writer_url.username, custody_url.username, reader_url.username})
            == 3,
            "native_demo_distinct_restricted_database_roles_required",
        )
        tls_options = (
            {"connect_args": {"ssl": native_pg_tls_context}}
            if native_pg_tls_context is not None
            else {}
        )
        custody_engine = create_async_engine(
            custody_url, poolclass=NullPool, pool_pre_ping=True, **tls_options
        )
        reader_engine = create_async_engine(
            reader_url, poolclass=NullPool, pool_pre_ping=True, **tls_options
        )
        _need(
            custody._native_engine(custody_engine)
            and custody._native_engine(reader_engine),
            "native_demo_restricted_native_engines_required",
        )
        if native_pg_tls_context is not None:
            _need(
                all(
                    custody._closure(engine.sync_engine.pool._creator)
                    .get("cparams", {})
                    .get("ssl")
                    is native_pg_tls_context
                    for engine in (custody_engine, reader_engine)
                ),
                "native_demo_restricted_tls_context_invalid",
            )
        return ConfiguredNativeDemoFactoriesV2(
            AsyncSessionFactory,
            async_sessionmaker(
                bind=custody_engine, autoflush=False, expire_on_commit=False
            ),
            async_sessionmaker(
                bind=reader_engine, autoflush=False, expire_on_commit=False
            ),
            custody_engine,
            reader_engine,
        )
    except NativeDemoCallerReadinessErrorV2:
        raise
    except Exception:  # noqa: BLE001 -- never serialize a private DSN/URL or role error.
        raise NativeDemoCallerReadinessErrorV2(
            "native_demo_restricted_factory_selection_failed"
        ) from None


def _configured_demo_selector_scan_tokens_v2(selection, *, key):
    """Actual earlier signature only to the private native scanner, even expired.

    This negative/evidence purpose does not replay a positive selection, renew
    anything or emit tokens through the consumer record, API or public report.
    """
    source_module = sys.modules.get(
        "app.trade_qualification.native_controlled_account_source_v6"
    )
    _need(type(source_module) is ModuleType, "native_demo_selector_scan_key_required")
    original_key = vars(source_module).get("_SCAN_KEY_V6")
    _need(
        type(original_key) is object and key is original_key,
        "native_demo_selector_scan_key_required",
    )
    state = (
        _SELECTIONS.get(selection)
        if type(selection) is ConfiguredDemoIdentitySelectionV2
        else None
    )
    _need(type(state) is dict, "native_demo_selector_scan_source_missing")
    signature = state.get("selector_signature")
    _need(
        type(signature) is str
        and re.fullmatch(r"[A-Za-z0-9+/]{43}=", signature) is not None,
        "native_demo_selector_scan_source_missing",
    )
    return (signature,)
