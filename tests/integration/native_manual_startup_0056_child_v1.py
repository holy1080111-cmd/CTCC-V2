"""Isolated TLS PostgreSQL startup test; signed account identity is synthetic.

This child has no venue credentials. It is restricted to the disposable CTCC
test database/roles and runs genuine source/role checks and recovery SQL.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import ssl
from pathlib import Path

from scripts import manifest

_SOURCE = Path(__file__).resolve().parents[2]
_SHA = re.compile(r"[0-9a-f]{64}\Z", re.ASCII)
_HOST = re.compile(r"ctcc-final-[0-9a-f]{12}-postgres\Z", re.ASCII)
_DATABASE = re.compile(r"ctcc_native_obs56_[0-9a-f]{12}\Z", re.ASCII)
_ROLE = re.compile(r"ctcc_obs56_(writer|custody|frame)_[0-9a-f]{12}\Z", re.ASCII)
_DATABASE59 = re.compile(r"ctcc_demo59_([0-9a-f]{12})\Z", re.ASCII)
_DATABASE62 = re.compile(r"ctcc_demo58_([0-9a-f]{12})\Z", re.ASCII)
_RECOVERY59_REVISIONS = {"recovery59_cold": (7, 9), "recovery59_restart": (9, 10)}
_POST_RECOVERY_HEADS = {"post_recovery62": "0062", "post_recovery63": "0063"}
_SCOPE = "730037"
_STAGE = ["source"]


def _need(condition):
    if condition is not True:
        raise ValueError("native_manual_demo_pg_child_denied")


async def _check():
    expected = os.environ.get("CTCC_DEVVAL_EXPECTED_SOURCE_MANIFEST_SHA256")
    mode = os.environ.get("CTCC_MANUAL_STARTUP_CHILD_MODE", "positive")
    raw = (_SOURCE / "MANIFEST.sha256").read_bytes()
    _need(
        os.environ.get("CTCC_MANUAL_STARTUP_HERMETIC_CHILD") == "1"
        and (
            mode in ("positive", "deny_roles")
            or mode in _POST_RECOVERY_HEADS
            or mode in _RECOVERY59_REVISIONS
        )
        and type(expected) is str
        and _SHA.fullmatch(expected) is not None
        and hashlib.sha256(raw).hexdigest() == expected
        and manifest.read_manifest(_SOURCE / "MANIFEST.sha256")
        == manifest.build_manifest(_SOURCE)
    )
    _STAGE[0] = "settings"
    from sqlalchemy import text

    from app.config.settings import get_settings
    from app.core import native_account_restart_recovery_0056_v1 as account_stop
    from app.core import native_manual_demo_lifespan_0056_v1 as manual
    from app.core import native_role_witness_0056_v1 as witness
    from app.database import session as configured
    from app.database.repositories.demo_automation import (
        DemoAutomationRepository,
        DemoAutomationStateConflict,
    )
    from app.demo_automation import native_server_selectors_v2 as selectors
    from app.demo_automation.service import SafeDemoAutomation
    from app.domain.source_primitives import canonical
    from app.exchange.okx.private_rest import (
        DemoConfigSelectorObservationV2,
        OkxDemoPrivateRestClient,
    )
    from app.trade_qualification import demo_control
    from app.trade_qualification import (
        native_controlled_account_source_v6 as controlled,
    )

    settings = get_settings()
    manual.require_manual_demo_settings_0056_v1(settings)
    context = configured.native_pg_tls_context
    _need(
        settings is configured.settings
        and type(context) is ssl.SSLContext
        and context.check_hostname is True
        and context.verify_mode == ssl.CERT_REQUIRED
        and settings.okx_demo_allow_order_writes is False
        and settings.okx_demo_auto_execution is False
        and settings.okx_ws_enabled is False
        and settings.okx_demo_credentials_configured is True
        and settings.okx_live_credentials_configured is False
        and (
            settings.okx_demo_api_key.get_secret_value(),
            settings.okx_demo_api_secret.get_secret_value(),
            settings.okx_demo_api_passphrase.get_secret_value(),
        )
        == (
            "ctcc-hermetic-manual-key-only",
            "ctcc-hermetic-manual-secret-only",
            "ctcc-hermetic-manual-passphrase-only",
        )
    )
    selected = selectors.select_configured_native_demo_factories_v2()
    engines = (
        configured.engine,
        selected.custody_engine,
        selected.frame_reader_engine,
    )
    recovery59 = mode in _RECOVERY59_REVISIONS
    stopped_head = _POST_RECOVERY_HEADS.get(mode)
    original_handoff = OkxDemoPrivateRestClient.account_config_selector_v2
    try:
        _need(
            selected.writer_factory is configured.AsyncSessionFactory
            and all(
                engine.url.password is None
                and not engine.url.query
                and _HOST.fullmatch(engine.url.host or "") is not None
                for engine in engines
            )
            and len({engine.url.username for engine in engines}) == 3
            and len({(e.url.host, e.url.port, e.url.database) for e in engines}) == 1
        )
        if recovery59 or stopped_head:
            pattern = _DATABASE62 if stopped_head else _DATABASE59
            prefix = "ctcc_demo58" if stopped_head else "ctcc_demo59"
            match = pattern.fullmatch(engines[0].url.database or "")
            _need(match is not None)
            _need(
                tuple(engine.url.username for engine in engines)
                == tuple(f"{prefix}_{role}_{match[1]}" for role in ("w", "c", "f"))
            )
        else:
            _need(
                all(
                    _DATABASE.fullmatch(engine.url.database or "") is not None
                    and _ROLE.fullmatch(engine.url.username or "") is not None
                    for engine in engines
                )
            )
        uid = _SCOPE
        if stopped_head:
            from tests.integration.native_current58_reporting_child_v1 import (
                restrict_socket_routes,
            )

            uid = os.environ["CTCC_MANUAL_STARTUP_0062_FIXTURE_UID"]
            _need(re.fullmatch(r"[1-9][0-9]{5,19}", uid, re.ASCII) is not None)
            denied_socket = restrict_socket_routes(
                engines[0].url.host, engines[0].url.port or 5432
            )
        scope = demo_control.ControlScope("demo", uid)
        events = []
        account_readbacks = []

        async def synthetic_signed_account_handoff(client, *, retain_network=False):
            # Only the signed GET's identity observation is synthetic. The
            # configured recovery wrapper, settings validator, original selector,
            # registry, account stop SQL, commit/readback and disposal stay real.
            parent_stage = _STAGE[0]
            _STAGE[0] = "synthetic_signed_get"
            _need(type(client) is OkxDemoPrivateRestClient and retain_network is False)
            client._active_read_session().verify_current()
            events.append("synthetic_signed_account_handoff")
            rows = (
                {
                    "uid": uid,
                    "mainUid": uid,
                    "fixture": "synthetic_identity_no_exchange",
                },
            )
            observation = DemoConfigSelectorObservationV2(
                data=rows,
                raw_body=canonical({"code": "0", "data": list(rows)}),
                request_signature=base64.b64encode(
                    hashlib.sha256(b"ctcc-hermetic-identity-fixture-only").digest()
                ).decode("ascii"),
            )
            _STAGE[0] = parent_stage
            return observation

        _STAGE[0] = "runtime_head"
        if stopped_head:
            async with configured.AsyncSessionFactory() as reader, reader.begin():
                await reader.execute(text("SET TRANSACTION READ ONLY"))
                head = (
                    await reader.execute(
                        text("SELECT version_num FROM public.alembic_version")
                    )
                ).scalar_one()
            _need(head == stopped_head and not events)
        else:
            head = await selectors._observe_runtime_database_head_v2(selected)
            _need(head == ("0059" if recovery59 else "0056") and not events)
        events.append("actual_runtime_head")
        OkxDemoPrivateRestClient.account_config_selector_v2 = (
            synthetic_signed_account_handoff
        )
        if stopped_head:
            return await _check_post_recovery_stopped(
                configured,
                selected,
                scope,
                events,
                expected,
                denied_socket,
                stopped_head,
            )
        if recovery59:
            return await _check_recovery_only_0059(
                configured, selected, scope, events, expected, mode
            )
        repository = DemoAutomationRepository(configured.AsyncSessionFactory)
        if mode == "deny_roles":
            automation = SafeDemoAutomation(settings=settings, repository=repository)
            _STAGE[0] = "manual_startup"
            try:
                await manual.start_manual_demo_0056_v1(
                    settings, configured.AsyncSessionFactory, automation
                )
            except manual.NativeManualDemoStartup0056Error:
                _need(
                    events == ["actual_runtime_head"] and automation._recovered is False
                )
                return {
                    "status": "EXPECTED_DENIAL",
                    "reason": "actual_role_drift_before_account_handoff_or_recovery",
                    "exchange_requests": 0,
                    "order_writes": 0,
                    "startup_admission": False,
                    "execution_authority": False,
                }
            _STAGE[0] = "unexpected_role_admission"
            _need(False)
        original_state = await repository.load_state()
        _need(original_state["_control_revision"] == 7)
        _need(original_state["_restart_latch_required"] is True)
        snapshots = []
        for expected_revision in (8, 9):
            # Each fresh real service starts unrecovered; no flag is patched.
            automation = SafeDemoAutomation(settings=settings, repository=repository)
            _need(automation._recovered is False)
            _STAGE[0] = "manual_startup"
            await manual.start_manual_demo_0056_v1(
                settings, configured.AsyncSessionFactory, automation
            )
            _STAGE[0] = "independent_readback"
            durable = await repository.load_state()
            status = await automation.status()
            roles = await witness.observe_restricted_native_roles_0056_witness_v1(
                selected, source=_SOURCE
            )
            account_readbacks.append(
                await account_stop._observe_stop(selected, roles, scope)
            )
            async with configured.AsyncSessionFactory() as reader, reader.begin():
                row = tuple(
                    (
                        await reader.execute(
                            text("""
                    SELECT control_revision, armed, emergency_stop,
                           restart_latch_required, pg_catalog.pg_current_xact_id()::text,
                           (SELECT ssl FROM pg_catalog.pg_stat_ssl
                            WHERE pid=pg_catalog.pg_backend_pid())
                    FROM public.demo_automation_state WHERE id=1
                """)
                        )
                    ).one()
                )
            _need(
                durable["_control_revision"] == expected_revision
                and durable["armed"] is False
                and durable["emergency_stop"] is True
                and durable["_restart_latch_required"] is True
                and status.recovered is True
                and status.armed is False
                and status.emergency_stop is True
                and row[:4] == (expected_revision, False, True, True)
                and type(row[4]) is str
                and row[5] is True
            )
            snapshots.append((durable, row[4]))
        _need(
            snapshots[0][1] != snapshots[1][1]
            and len(account_readbacks) == 2
            and account_readbacks[0].state.revision == 3
            and account_readbacks[1].state == account_readbacks[0].state
            and events
            == [
                "actual_runtime_head",
                "synthetic_signed_account_handoff",
                "synthetic_signed_account_handoff",
            ]
        )
        _STAGE[0] = "stale_cas"
        stale = {**snapshots[0][0], "_control_revision": 9}
        try:
            await repository.save_state(stale)
        except DemoAutomationStateConflict:
            pass
        else:
            _need(False)
        _need(await repository.load_state() == snapshots[1][0])

        _STAGE[0] = "source_only_recovery_refusal"
        from app.demo_automation.native_source_only_v1 import _dispose

        selection = source_factories = None
        client = OkxDemoPrivateRestClient(settings=settings)
        try:
            with client.pinned_read_session() as lease:
                selection = (
                    await selectors.select_configured_demo_source_identity_0056_v1(
                        private_client=client,
                        read_session=lease,
                        instrument_ids=("BTC-USDT-SWAP",),
                    )
                )
                source_factories = selection.factories
                _need(
                    selectors._record(selection)["source_roles_0056"]
                    is selection.source_roles_0056
                )
                try:
                    selectors._replay_configured_demo_recovery_identity_v2(
                        selection, key=controlled._SOURCE_KEY_V6
                    )
                except selectors.NativeDemoCallerReadinessErrorV2 as error:
                    _need(str(error) == "native_demo_runtime_selector_purpose_refused")
                else:
                    _need(False)
        finally:
            await _dispose(selection, source_factories)
        return {
            "schema": "ctcc.native_manual_demo.actual_pg_child.v1",
            "status": "PASS",
            "source_manifest_sha256": expected,
            "database_head": head,
            "actual_configured_tls_writer": True,
            "head_probe_preceded_account_handoff": True,
            "actual_source_and_role_checks": True,
            "genuine_recover_cas_revisions": [7, 8, 9],
            "independent_readback_transactions": 2,
            "account_arm_revoked_and_reread": True,
            "stale_shared_cas_refused": True,
            "signed_account_handoff": "synthetic_fixture_scope_no_exchange",
            "source_only_recovery_check": "synthetic_signed_selector_with_actual_role_verification_refused",
            "exchange_requests": 0,
            "order_writes": 0,
            "startup_admission": False,
            "execution_authority": False,
        }
    finally:
        OkxDemoPrivateRestClient.account_config_selector_v2 = original_handoff
        await selectors._dispose_failed_selection_factories_v2(selected)
        await configured.engine.dispose()


async def _check_recovery_only_0059(
    configured, selected, scope, events, expected, mode
):
    from unittest.mock import patch

    import httpx
    from sqlalchemy import text

    from app.core import native_account_restart_recovery_0056_v1 as account_stop
    from app.core import native_only_lifespan as original
    from app.core import native_role_witness_0056_v1 as witness
    from app.domain import native_database_profile_v1 as profiles

    before, after = _RECOVERY59_REVISIONS[mode]
    initially_stopped = mode == "recovery59_restart"
    factory = configured.AsyncSessionFactory
    attempted = []

    async def refuse_external_http(*_, **__):
        attempted.append("external_http")
        _need(False)

    _STAGE[0] = "recovery59_before"
    _need(
        await original.inspect_existing_control(factory)
        == original.ExistingControl(
            before, False, initially_stopped, initially_stopped, initially_stopped
        )
    )
    with patch.object(
        httpx.AsyncHTTPTransport, "handle_async_request", refuse_external_http
    ):
        from app import main

        app = main.app
        _need(
            main.AsyncSessionFactory is factory
            and main.engine is configured.engine
            and main.safe_demo_automation._recovered is False
        )
        _STAGE[0] = "recovery59_lifespan"
        async with app.router.lifespan_context(app):
            _need(
                app.state.native_manual_demo_recovery_confirmed is True
                and app.state.native_manual_demo_database_head == "0059"
            )
            service = await main.safe_demo_automation.status()
            _need(
                service.recovered is True
                and service.armed is service.running is service.run_in_progress is False
                and service.capability_enabled is service.demo_writes_enabled is False
                and service.emergency_stop is service.locked is True
                and main.notion_outbox_runtime._thread is None
                and main.submission_outbox_runtime._thread is None
            )
            _STAGE[0] = "recovery59_http"
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://ctcc-native-test.invalid",
                headers={"X-CTCC-Token": configured.settings.api_token_value},
            ) as client:
                ready = await client.get("/readiness")
                _need(
                    ready.status_code == 200
                    and ready.json()
                    == {
                        "status": "MANUAL_DEMO_RECOVERY_READY",
                        "database_head": "0059",
                        "startup_recovery_confirmed": True,
                        "execution_authority": False,
                        "recovery_only": True,
                    }
                )
                for action in (
                    "arm-execute",
                    "entry-hold",
                    "configure-leverage",
                    "clear-stop",
                    "initialize-policy-counter",
                ):
                    denied = await client.post(
                        f"/api/demo-automation/native/{action}", json={}
                    )
                    _need(
                        denied.status_code == 409
                        and denied.json()
                        == {"detail": "native_manual_demo_recovery_only"}
                    )
    _need(
        app.state.native_manual_demo_recovery_confirmed is False
        and app.state.native_manual_demo_database_head is None
        and not attempted
        and events == ["actual_runtime_head", "synthetic_signed_account_handoff"]
    )
    _STAGE[0] = "recovery59_independent_readback"
    roles = await witness.observe_restricted_native_roles_0056_witness_v1(
        selected, source=_SOURCE, profile=profiles.DB0059
    )
    _need(
        roles.observation.database_head == "0059"
        and roles.startup_admission is roles.execution_authority is False
    )
    accounts, xids = [], set()
    for _ in range(2):
        accounts.append(
            await account_stop._observe_stop(
                selected, roles, scope, profile=profiles.DB0059
            )
        )
        async with factory() as reader, reader.begin():
            row = (
                await reader.execute(
                    text("""
                    SELECT control_revision, armed, emergency_stop, locked,
                           restart_latch_required, pg_catalog.pg_current_xact_id()::text,
                           (SELECT ssl FROM pg_catalog.pg_stat_ssl
                            WHERE pid=pg_catalog.pg_backend_pid())
                    FROM public.demo_automation_state WHERE id=1
                """)
                )
            ).one()
        _need(row[:5] == (after, False, True, True, True) and row[6] is True)
        _need(type(row[5]) is str and row[5].isascii() and row[5].isdigit())
        xids.add(row[5])
    _need(
        len(xids) == 2
        and accounts[0].state.revision == 3
        and accounts[0].state == accounts[1].state
        and accounts[0].event_sha256 == accounts[1].event_sha256
    )
    return {
        "schema": "ctcc.native_manual_demo.actual_pg_child.0059.v1",
        "status": "PASS",
        "source_manifest_sha256": expected,
        "database_head": "0059",
        "mode": mode,
        "actual_configured_tls_writer": True,
        "shared_control_cas_revisions": [before, after],
        "independent_readback_transactions": len(xids),
        "account_stop_event_sha256": accounts[0].event_sha256,
        "recovery_only_http_verified": True,
        "armed": False,
        "emergency_stop": True,
        "restart_latch_required": True,
        "signed_account_handoff": "synthetic_fixture_scope_no_exchange",
        "exchange_requests": 0,
        "order_writes": 0,
        "execution_authority": False,
    }


async def _check_post_recovery_stopped(
    configured, selected, scope, events, expected, denied_socket, database_head
):
    from unittest.mock import patch

    import httpx

    from app.core import native_account_restart_recovery_0056_v1 as account_stop
    from app.core import native_only_lifespan as original
    from app.core import native_role_witness_0056_v1 as witness
    from app.domain import native_database_profile_v1 as profiles

    stage = f"stopped{database_head[-2:]}"
    profile = profiles.from_head(database_head)
    _STAGE[0] = f"{stage}_before"
    factory = configured.AsyncSessionFactory
    before = await original.inspect_existing_control(factory)
    _need(before == original.ExistingControl(before.revision, False, True, True, True))
    if database_head == "0063":
        _STAGE[0] = "stopped63_role_witness"
    roles = await witness.observe_restricted_native_roles_0056_witness_v1(
        selected, source=_SOURCE, profile=profile
    )
    _need(
        roles.observation.database_head == database_head
        and roles.startup_admission is roles.execution_authority is False
    )
    if database_head == "0063":
        _STAGE[0] = "stopped63_account_stop"
    stopped = await account_stop._observe_stop(selected, roles, scope, profile=profile)
    attempted = []

    async def refuse_external_http(*_, **__):
        attempted.append("external_http")
        _need(False)

    with patch.object(
        httpx.AsyncHTTPTransport, "handle_async_request", refuse_external_http
    ):
        try:
            await account_stop.recover_configured_account_restart_0062_v1(
                "BTC-USDT-SWAP", reconcile_only=False
            )
        except account_stop.NativeAccountRestartRecovery0056Error:
            pass
        else:
            _need(False)
        _need(events == ["actual_runtime_head"])
        from app import main

        app = main.app
        _need(
            main.AsyncSessionFactory is factory
            and main.engine is configured.engine
            and main.safe_demo_automation._recovered is False
        )
        _STAGE[0] = f"{stage}_lifespan"
        async with app.router.lifespan_context(app):
            _need(
                app.state.native_manual_demo_recovery_confirmed is True
                and app.state.native_manual_demo_database_head == database_head
                and main.notion_outbox_runtime._thread is None
                and main.submission_outbox_runtime._thread is None
            )
            _STAGE[0] = f"{stage}_http"
            authorization = {"X-CTCC-Token": configured.settings.api_token_value}
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://ctcc-native-test.invalid",
            ) as client:
                ready = await client.get("/readiness")
                _need(
                    ready.status_code == 200
                    and ready.json()
                    == {
                        "status": "NATIVE_MANUAL_DEMO_POST_RECOVERY_STOPPED_V1",
                        "database_head": database_head,
                        "startup_recovery_confirmed": True,
                        "execution_authority": False,
                        "observation_only": True,
                    }
                )
                dashboard = await client.get("/dashboard")
                _need(
                    dashboard.status_code == 200
                    and dashboard.headers["content-type"].startswith("text/html")
                    and "<h1>Demo 停止狀態</h1>" in dashboard.text
                    and not any(
                        f'id="{control_id}"' in dashboard.text
                        for control_id in (
                            "stop",
                            "emergencyStop",
                            "loadJournal",
                            "reconcile",
                            "entryHold",
                            "armExecute",
                            "configureLeverage",
                            "clearStop",
                            "initializeCounter",
                        )
                    )
                )
                prefix = "/api/demo-automation"
                _need((await client.get(f"{prefix}/status")).status_code == 401)
                status = await client.get(f"{prefix}/status", headers=authorization)
                _need(status.status_code == 200)
                data = status.json()
                _need(
                    data["armed"] is data["running"] is data["run_in_progress"] is False
                    and data["capability_enabled"]
                    is data["demo_writes_enabled"]
                    is False
                    and data["emergency_stop"] is data["locked"] is True
                )
                history = await client.get(f"{prefix}/history", headers=authorization)
                _need(history.status_code == 200 and history.json() == [])
                for suffix in (
                    "stop",
                    "emergency-stop",
                    "native/arm-execute",
                    "native/entry-hold",
                    "native/configure-leverage",
                    "native/reconcile",
                    "native/clear-stop",
                    "native/initialize-policy-counter",
                ):
                    denied = await client.post(
                        f"{prefix}/{suffix}", headers=authorization, json={}
                    )
                    _need(
                        denied.status_code == 409
                        and denied.json()
                        == {"detail": "native_manual_demo_observation_only"}
                    )
                journal = await client.get(
                    f"{prefix}/native/journal", headers=authorization
                )
                _need(
                    journal.status_code == 409
                    and journal.json()
                    == {"detail": "native_manual_demo_observation_only"}
                )
                _STAGE[0] = f"{stage}_independent_readback"
                xids = await _read_stopped_control(
                    factory,
                    selected,
                    roles,
                    scope,
                    stopped,
                    before.revision + 1,
                    profile,
                )
                race_revision = await _check_stopped_current_reconciliation(
                    configured,
                    selected,
                    roles,
                    scope,
                    stopped,
                    before.revision + 1,
                    client,
                    authorization,
                    profile,
                )
    _need(
        app.state.native_manual_demo_recovery_confirmed is False
        and app.state.native_manual_demo_database_head is None
        and not attempted
        and not denied_socket[0]
        and events
        == ["actual_runtime_head", *(["synthetic_signed_account_handoff"] * 3)]
    )
    return {
        "schema": f"ctcc.native_manual_demo.actual_pg_child.{database_head}.v1",
        "status": "PASS",
        "database_head": database_head,
        "source_manifest_sha256": expected,
        "shared_control_cas_revisions": [before.revision, before.revision + 1],
        "independent_readback_transactions": len(xids),
        "account_stop_event_sha256": stopped.event_sha256,
        "observation_only_http_verified": True,
        "current_reconciliation_local_state_preserved": True,
        "current_reconciliation_pending_race_refused": True,
        "independent_race_stop_revision": race_revision,
        "signed_account_handoff": "synthetic_fixture_scope_no_exchange",
        "postgres_socket_routes_only": True,
        "exchange_requests": 0,
        "order_writes": 0,
        "execution_authority": False,
    }


async def _read_stopped_control(
    factory, selected, roles, scope, stopped, revision, profile
):
    from sqlalchemy import text

    from app.core import native_account_restart_recovery_0056_v1 as account_stop

    xids = set()
    for _ in range(2):
        account = await account_stop._observe_stop(
            selected, roles, scope, profile=profile
        )
        _need(
            account.state == stopped.state
            and account.event_sha256 == stopped.event_sha256
        )
        async with factory() as reader, reader.begin():
            row = (
                await reader.execute(
                    text("""
                    SELECT control_revision, armed, emergency_stop, locked,
                           restart_latch_required, pg_catalog.pg_current_xact_id()::text,
                           (SELECT ssl FROM pg_catalog.pg_stat_ssl
                            WHERE pid=pg_catalog.pg_backend_pid())
                    FROM public.demo_automation_state WHERE id=1
                    """)
                )
            ).one()
        _need(row[:5] == (revision, False, True, True, True) and row[6] is True)
        _need(type(row[5]) is str and row[5].isascii() and row[5].isdigit())
        xids.add(row[5])
    _need(len(xids) == 2)
    return xids


async def _check_stopped_current_reconciliation(
    configured,
    selected,
    roles,
    scope,
    stopped,
    revision,
    client,
    authorization,
    profile,
):
    from datetime import UTC, datetime, timedelta
    from unittest.mock import patch

    from app.core import native_stopped_demo_reconciliation_0062_v1 as reconciliation
    from app.database.repositories.demo_automation import DemoAutomationRepository
    from app.demo_automation import native_server_selectors_v2 as selectors
    from app.domain.source_primitives import canonical, sha
    from app.trade_qualification import account_capture
    from app.trade_qualification.account_current_source_verifier import (
        V7_INVENTORY_STREAMS,
    )

    stage = f"stopped{profile.value[-2:]}"
    _STAGE[0] = f"{stage}_current_reconciliation"
    path = "/api/demo-automation/native/current-reconciliation"
    factory = configured.AsyncSessionFactory
    root = Path(configured.settings.okx_demo_native_evidence_root)
    counts = tuple(sorted((stream, 0) for stream in V7_INVENTORY_STREAMS))
    requested = []
    pending, release = asyncio.Event(), asyncio.Event()

    async def observe_declared_inventory(selection, *, barrier_completed_at):
        data = selectors._record(selection)
        plan = data["evidence"].current_plan
        _need(
            selectors._selection_database_profile_0056(selection) is profile
            and plan.expected_uid == scope.account_id
        )
        # This is the declared source-result seam. The selector, DB reads,
        # clock/barrier checks and publication are the production code paths.
        packet = canonical(
            {
                "schema": f"ctcc.{stage}.declared_current_fixture.v1",
                "sequence": len(requested),
            }
        )
        plan_sha = account_capture.plan_sha256(plan)
        observation = canonical(
            {"fixture_packet_sha256": sha(packet), "plan_sha256": plan_sha}
        )
        requested.append((packet, observation))
        if len(requested) == 2:
            pending.set()
            await release.wait()
        await asyncio.sleep(0.001)
        observed_at = datetime.now(UTC)
        _need(observed_at > barrier_completed_at)
        return reconciliation.exchange_inventory.NativeDemoCurrentInventory0062V1(
            status="OBSERVED_EMPTY_CURRENT_QUERIES",
            observed_at=observed_at,
            expires_at=observed_at + timedelta(seconds=20),
            counts=counts,
            packet_sha256=sha(packet),
            plan_sha256=plan_sha,
            digest=sha(observation),
            observation_bytes=observation,
            packet_bytes=packet,
        )

    _need(not list(root.iterdir()))
    with patch.object(
        reconciliation.exchange_inventory,
        "observe_fresh_current_demo_inventory_0062_v1",
        observe_declared_inventory,
    ):
        _need((await client.get(path)).status_code == 401 and not requested)
        positive = await client.get(path, headers=authorization)
        _need(
            positive.status_code == 200
            and positive.headers.get("cache-control") == "no-store"
        )
        payload = positive.json()
        evidence_id = payload["evidence_id"]
        _need(
            payload["status"] == "CURRENT_INVENTORY_EMPTY"
            and payload["database_head"] == profile.value
            and payload["account_complete"]
            is payload["history_complete"]
            is payload["execution_authority"]
            is False
            and payload["owner_only_local_tables_verified"] is (profile.value == "0063")
            and payload["current_inventory_row_counts"] == dict(counts)
            and "local_checkpoint" not in payload
            and "uid" not in payload
            and type(evidence_id) is str
            and re.fullmatch(
                rf"stopped-demo{profile.value}-[a-f0-9]{{32}}", evidence_id, re.ASCII
            )
            is not None
            and len(requested) == 1
        )
        evidence = root / evidence_id
        evidence_hashes = {
            "account-packet.json": payload["exchange_packet_sha256"],
            "exchange-observation.json": payload["exchange_observation_sha256"],
            "reconciliation.json": payload["receipt_sha256"],
        }
        accepted_files = {file.name: file.read_bytes() for file in evidence.iterdir()}
        _need(
            {name: sha(raw) for name, raw in accepted_files.items()} == evidence_hashes
            and (
                accepted_files["account-packet.json"],
                accepted_files["exchange-observation.json"],
            )
            == requested[0]
        )
        await _read_stopped_control(
            factory, selected, roles, scope, stopped, revision, profile
        )

        _STAGE[0] = f"{stage}_current_reconciliation_race"
        response = asyncio.create_task(client.get(path, headers=authorization))
        waiting = asyncio.create_task(pending.wait())
        try:
            async with asyncio.timeout(40):
                complete, _ = await asyncio.wait(
                    (waiting, response), return_when=asyncio.FIRST_COMPLETED
                )
                _need(waiting in complete and response not in complete)
                advanced = await DemoAutomationRepository(factory).latch_emergency_stop(
                    "fixture_reconciliation_race"
                )
                _need(advanced == revision + 1)
                release.set()
                stale = await response
        finally:
            release.set()
            for task in (waiting, response):
                if not task.done():
                    task.cancel()
            await asyncio.gather(waiting, response, return_exceptions=True)
        _need(
            stale.status_code == 409
            and stale.headers.get("cache-control") == "no-store"
            and stale.json()
            == {"detail": "stopped_demo_current_reconciliation_refused"}
            and len(requested) == 2
            and set(root.iterdir()) == {evidence}
            and {file.name: file.read_bytes() for file in evidence.iterdir()}
            == accepted_files
        )
        await _read_stopped_control(
            factory, selected, roles, scope, stopped, advanced, profile
        )
    return advanced


def main():
    try:
        result = asyncio.run(_check())
    except Exception:  # noqa: BLE001 -- report a fixed stage, never private DB values.
        print(
            json.dumps(
                {
                    "status": "FAIL",
                    "code": "native_manual_demo_pg_child_denied",
                    "stage": _STAGE[0],
                },
                separators=(",", ":"),
            )
        )
        return 2
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
