"""Actual DB0058/TLS Control and source replay with a synthetic Demo venue.

The restricted roles, schema, journal, carrier, file custody and replay are
real in the isolated lab. The loopback venue and host status are test inputs.
"""

import os
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from app.core import native_stopped_control_genesis_0056_v1 as account
from app.core.native_role_witness_0056_v1 import (
    observe_restricted_native_roles_0056_witness_v1,
)
from app.database.repositories import native_legacy_control_genesis_0056_v1 as legacy
from app.database.repositories.demo_control import DemoControlRepository
from app.database.repositories.demo_control_current56_v1 import (
    DemoControlRepository0056V1,
)
from app.demo_automation import native_current_source_0056_v1 as source
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import sha
from app.trade_qualification.demo_control import ControlPins, ControlScope
from scripts.native_owner_route_preflight_0056_v1 import OwnerRoutePinsV1
from tests.integration.test_native_demo_profile_0058_pg import (
    _actual58_demo_lab as _actual58_demo_lab,  # noqa: PLC0414
)
from tests.original_account_tls_fixture import (
    shared_history_original_tls_contexts as shared_history_original_tls_contexts,  # noqa: PLC0414
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
ROOT = Path(__file__).resolve().parents[2]
_STOPPED_SCOPE = ControlScope("demo", "730058")


async def _prepared(lab):
    owner, selected, _ = lab
    roles = await observe_restricted_native_roles_0056_witness_v1(
        selected, source=ROOT, profile=profiles.DB0058
    )
    # Explicit synthetic ingress only. No row below claims that this UID has
    # been read from OKX, has no exposure, or is a verified flat account.
    scope = _STOPPED_SCOPE
    async with selected.writer_factory() as session, session.begin():
        created, state, event = await account._stage_genesis(
            session, selected, roles, scope, profile=profiles.DB0058
        )
        assert created is True and state.emergency_stop is True
        assert state.arm_request_id is None
    observed = await account._read_committed_genesis(
        selected, roles, scope, profile=profiles.DB0058
    )
    assert observed.event_sha256 == event
    async with owner.connect() as connection:
        row = (
            await connection.execute(
                text("""SELECT (SELECT oid::bigint FROM pg_database WHERE datname=current_database()),
 (SELECT oid::bigint FROM pg_roles WHERE rolname=current_user),
 (SELECT system_identifier::text FROM pg_control_system())""")
            )
        ).one()
    route = OwnerRoutePinsV1(
        sha((ROOT / "MANIFEST.sha256").read_bytes()),
        os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256"],
        sha(row[2].encode()),
        owner.url.host,
        owner.url.port or 5432,
        owner.url.database,
        owner.url.username,
        row[0],
        row[1],
        "0058",
    )
    return owner, selected, roles, event, route


async def test_actual0058_stopped_genesis_and_owner_legacy_seed_replay_same_real_incarnation(
    _actual58_demo_lab,
):
    owner, selected, roles, event, route = await _prepared(_actual58_demo_lab)
    factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    first = await legacy.seed_owner_legacy_control_genesis_0056_v1(
        factory,
        event_sha256=event,
        pins=route,
        server_incarnation_sha256=roles.server_incarnation_sha256,
        reconcile_only=False,
        profile=profiles.DB0058,
    )
    assert first.database_head == "0058" and first.status == "STOPPED_CREATED"
    assert first.armed is first.startup_admission is first.execution_authority is False
    await legacy.read_restricted_legacy_control_genesis_0056_v1(
        selected, roles, event_sha256=event, expected_at=first.updated_at
    )
    second = await legacy.seed_owner_legacy_control_genesis_0056_v1(
        factory,
        event_sha256=event,
        pins=route,
        server_incarnation_sha256=roles.server_incarnation_sha256,
        reconcile_only=True,
        profile=profiles.DB0058,
    )
    assert second.status == "STOPPED_OBSERVED" and second.updated_at == first.updated_at
    async with selected.writer_factory() as session, session.begin():
        row = (
            await session.execute(
                text(
                    "SELECT armed, emergency_stop, baseline_equity, peak_equity, risk_peak_equity, control_revision FROM demo_automation_state WHERE id=1"
                )
            )
        ).one()
        assert tuple(row) == (False, True, None, None, None, 1)
        assert (
            await session.scalar(
                text("SELECT count(*) FROM demo_policy_counter_initializations_v1")
            )
            == 0
        )
        assert (
            await session.scalar(
                text("SELECT count(*) FROM qualification_reservations")
            )
            == 0
        )


async def test_actual0058_wrong_owner_incarnation_refuses_without_legacy_write(
    _actual58_demo_lab,
):
    owner, selected, _roles, event, route = await _prepared(_actual58_demo_lab)
    factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    with pytest.raises(legacy.LegacyControlGenesis0056Error):
        await legacy.seed_owner_legacy_control_genesis_0056_v1(
            factory,
            event_sha256=event,
            pins=route,
            server_incarnation_sha256="0" * 64,
            reconcile_only=False,
            profile=profiles.DB0058,
        )
    async with selected.writer_factory() as session, session.begin():
        assert (
            await session.scalar(text("SELECT count(*) FROM demo_automation_state"))
            == 0
        )
        assert (
            await session.scalar(
                text("SELECT emergency_stop FROM demo_account_controls")
            )
            is True
        )


async def test_actual0058_current_source_control_endpoints_require_stop_and_reject_epoch_change(
    _actual58_demo_lab,
):
    """DB0058 Control endpoints only; synthetic UID and no exchange acquisition."""
    owner, selected, roles, genesis, _ = await _prepared(_actual58_demo_lab)
    scope = _STOPPED_SCOPE
    before = await source._observe_control(
        selected, scope, roles, profile=profiles.DB0058
    )
    async with owner.connect() as connection:
        stored = (
            await connection.execute(
                text("""SELECT c.environment, c.account_id, c.control_revision,
                               c.owner_epoch, c.emergency_stop, c.arm_request_id,
                               j.event_sha256, clock_timestamp()
                        FROM public.demo_account_controls AS c
                        JOIN public.demo_control_journal AS j
                          USING (environment, account_id, control_revision)
                        WHERE c.environment = :environment AND c.account_id = :uid"""),
                {"environment": scope.environment, "uid": scope.account_id},
            )
        ).one()
    after = await source._observe_control(
        selected, scope, roles, profile=profiles.DB0058
    )

    assert stored[:-1] == (
        scope.environment,
        scope.account_id,
        1,
        0,
        True,
        None,
        genesis,
    )
    assert before.control.observed_at < stored[-1] <= after.control.observed_at
    assert before.database_head == after.database_head == "0058"
    assert before.control.state.scope == after.control.state.scope == scope
    assert before.control.event_sha256 == after.control.event_sha256 == genesis
    for observation in (before, after):
        assert observation.control.state.emergency_stop is True
        assert observation.control.state.arm_request_id is None
        assert (
            observation.issuance_authority is observation.execution_authority is False
        )
        assert observation.server_incarnation_sha256 == roles.server_incarnation_sha256
        assert observation.role_route_sha256 == roles.role_route_sha256
        assert (
            observation.writer_catalog.native_definitions_sha256
            == roles.observation.inherited_native_definitions_sha256
        )
    source._readback_control(before, after)

    pins = ControlPins("1" * 64, "2" * 64, "3" * 64)
    current = DemoControlRepository0056V1(
        selected,
        roles=roles,
        scope=scope,
        clock=lambda: datetime.now(UTC),
        expected_acquire_event=genesis,
        profile=profiles.DB0058,
    )
    advanced = await current.acquire(
        scope, owner_token=b"a" * 32, pins=pins, command_id="4" * 64
    )
    changed = await source._observe_control(
        selected, scope, roles, profile=profiles.DB0058
    )
    assert changed.control.state == advanced.state
    assert changed.control.state.owner_epoch == before.control.state.owner_epoch + 1
    assert changed.control.state.emergency_stop is True
    assert changed.control.event_sha256 == advanced.event_sha256 != genesis
    with pytest.raises(
        source.NativeCurrentSource0056Error,
        match="^native_current_0056_control_changed$",
    ):
        source._readback_control(before, changed)

    unlatched_scope = ControlScope("demo", "730059")
    owner_factory = async_sessionmaker(owner, autoflush=False, expire_on_commit=False)
    unlatched = await DemoControlRepository(
        owner_factory, clock=lambda: datetime.now(UTC)
    ).acquire(unlatched_scope, owner_token=b"b" * 32, pins=pins, command_id="5" * 64)
    assert unlatched.state.emergency_stop is False
    assert unlatched.state.arm_request_id is None
    with pytest.raises(
        source.NativeCurrentSource0056Error,
        match="^native_current_0056_control_refused$",
    ):
        await source._observe_control(
            selected, unlatched_scope, roles, profile=profiles.DB0058
        )


def _configure_installed_current_0058(monkeypatch, tmp_path, selected, secret):
    from app.config import settings as config
    from app.config import windows_tool_profile_0058_v1 as profile_config
    from app.database import session as database_session
    from app.database.repositories import public_runtime_bundle_custody as custody
    from app.demo_automation import native_server_selectors_v2 as selectors
    from app.domain.source_primitives import canonical
    from tests.native_private_temp_v1 import _private_root_path

    root = _private_root_path(tmp_path)
    profile = root / "tool-profile.json"
    raw = canonical({"scope": "isolated_db0058_synthetic_venue"})
    with source.storage._root_context(root) as directory:
        directory.publish(profile.name, raw)
    assert profile_config._private(profile) == raw

    writer = selected.writer_factory.kw["bind"]
    ca_file = os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_FILE"]
    ca_sha = os.environ["CTCC_DEVVAL_CUSTODY_TEST_TLS_CA_SHA256"]
    settings = config.Settings(
        _env_file=None,
        environment="production",
        trading_mode="okx_demo",
        api_token=sha(b"isolated-current58-harness"),
        database_url=writer.url.render_as_string(hide_password=False),
        ctcc_native_demo_manual_lifespan_0056_v1=True,
        ctcc_native_pg_tls_ca_file=ca_file,
        ctcc_native_pg_tls_ca_sha256=ca_sha,
        okx_demo_enabled=True,
        okx_demo_api_key=secret.api_key,
        okx_demo_api_secret=secret.api_secret,
        okx_demo_api_passphrase=secret.passphrase,
        okx_demo_observability_enabled=False,
        okx_demo_soak_enabled=False,
        okx_demo_read_max_retries=0,
        okx_demo_native_evidence_root=str(root),
        okx_demo_native_custody_database_url=selected.custody_engine.url.render_as_string(
            hide_password=False
        ),
        okx_demo_native_frame_reader_database_url=selected.frame_reader_engine.url.render_as_string(
            hide_password=False
        ),
        paper_persistence_enabled=False,
        paper_auto_ticks=False,
    )
    # Install the lab's actual restricted TLS writer into the service globals.
    # The original selector opens fresh restricted custody and reader engines.
    ssl_context = custody._closure(writer.sync_engine.pool._creator)["cparams"]["ssl"]
    monkeypatch.setenv(profile_config.ENVIRONMENT_NAME, str(profile))
    monkeypatch.setattr(config, "get_settings", lambda: settings)
    monkeypatch.setattr(selectors, "get_settings", lambda: settings)
    monkeypatch.setattr(database_session, "settings", settings)
    monkeypatch.setattr(
        database_session, "AsyncSessionFactory", selected.writer_factory
    )
    monkeypatch.setattr(database_session, "engine", writer)
    monkeypatch.setattr(database_session, "native_pg_tls_context", ssl_context)
    monkeypatch.setattr(
        database_session,
        "native_pg_tls_settings_pin",
        (settings.database_url, ca_file, ca_sha),
    )
    return root, profile, sha(raw)


def _synthetic_current_0058_rows(value, at_ms):
    if type(value) is list:
        return [_synthetic_current_0058_rows(item, at_ms) for item in value]
    if type(value) is not dict:
        return value
    replacements = {
        "uid": _STOPPED_SCOPE.account_id,
        "mainUid": "730060",
        **{key: str(at_ms) for key in ("ts", "cTime", "uTime", "fillTime")},
    }
    return {
        key: replacements[key]
        if key in replacements
        else _synthetic_current_0058_rows(item, at_ms)
        for key, item in value.items()
    }


async def test_actual0058_installed_current_source_replays_original_chain_and_stays_stopped(
    _actual58_demo_lab, shared_history_original_tls_contexts, monkeypatch, tmp_path
):
    from app.database.repositories.account_capture_journal import (
        AccountCaptureJournalRepository,
    )
    from app.database.repositories.public_runtime_bundle_custody import (
        RuntimeBundleCustodyRepository,
    )
    from app.domain import native_clock
    from app.domain.source_primitives import decode
    from app.trade_qualification import account_capture as capture
    from app.trade_qualification import account_current_source_v4 as current
    from app.trade_qualification import account_observation_index as observed
    from app.trade_qualification import demo_operational_route_v4 as route
    from app.trade_qualification.reservations import LedgerScope
    from tests.original_account_tls_fixture import shared_history_original_tls_harness
    from tests.unit.mie.test_native_post_read_clock_v4 import synthetic_ipc_observation
    from tests.unit.test_account_native_proof import (
        declared_native_source,
        synthetic_host,
    )
    from tests.unit.test_qualification_account_capture import config, row, wire
    from tests.unit.test_qualification_account_collector import credentials

    owner, selected, roles, genesis, _ = await _prepared(_actual58_demo_lab)
    secret = credentials()
    root, profile, profile_sha = _configure_installed_current_0058(
        monkeypatch, tmp_path, selected, secret
    )
    # POSIX labs cannot observe W32Time. Only the synthetic OS status input is
    # substituted. UTC/monotonic samples, gateway ordering and PG time stay real.
    monkeypatch.setattr(
        native_clock,
        "native_os_clock",
        lambda: synthetic_host(
            native_clock.native_stamp, profile_id=native_clock.UPDATED_PROFILE_ID
        ),
    )
    monkeypatch.setattr(
        route,
        "native_os_clock_ipc",
        lambda: synthetic_ipc_observation(native_clock.native_stamp()),
    )
    requested_pages, _, _ = declared_native_source("fresh_flat", current_v7=True)
    requested_pages.insert(
        next(
            index
            for index, (stream, _) in enumerate(requested_pages)
            if stream == "orders_pending"
        ),
        ("orders_pending", [row("orders_pending", identifier="900")]),
    )
    config_rows = [_synthetic_current_0058_rows(config(), 0)]
    raw_expected = []
    # The synthetic balance represents unchanged state from before the anchor.
    balance_update_ms = native_clock.native_stamp()["utc_ns"] // 1_000_000

    def respond(stream, index, data):
        if stream in ("account_config", "exchange_time"):
            return None
        received_at, _ = harness.request_timing[index]
        micros = received_at // 1000
        row_time = (
            balance_update_ms if stream == "balance" else received_at // 1_000_000
        )
        body = wire(
            _synthetic_current_0058_rows(data, row_time),
            inTime=str(micros),
            outTime=str(micros),
        )
        raw_expected.append(body)
        return body

    async with shared_history_original_tls_harness(
        monkeypatch,
        shared_history_original_tls_contexts,
        change=respond,
        native_current=True,
    ) as harness:
        harness.script = [
            ("account_config", config_rows),
            ("account_config", config_rows),
            ("exchange_time", None),
            *requested_pages,
            ("exchange_time", None),
        ]
        result = await source.observe_installed_current_account_0058_v1(
            "BTC-USDT-SWAP", profile=profile, profile_sha256=profile_sha
        )
        harness.assert_closed()
        assert harness.native_acceptance is harness.execution_authority is False
        assert tuple(stream for stream, _ in harness.requests) == tuple(
            stream for stream, _ in harness.script
        )
        order_targets = [
            target for stream, target in harness.requests if stream == "orders_pending"
        ]
        assert len(order_targets) == 2
        assert "after=" not in order_targets[0] and "after=900" in order_targets[1]

    attempts = tuple(root.glob("db0058-current-*"))
    assert len(attempts) == 1
    receipt_name = "db0058-current-source-observation.json"
    with source.storage._root_context(attempts[0]) as directory:
        receipt_raw = directory.read(receipt_name, 32768)
    assert result.database_head == "0058"
    assert result.receipt_sha256 == sha(receipt_raw)
    assert result.admission == "DENY"
    assert result.account_complete is result.execution_authority is False
    document = decode(receipt_raw)
    assert document["current_page_chains_complete"] is True
    assert document["account_complete"] is document["post_g12_eligible"] is False
    assert document["execution_authority"] is False
    assert document["registration_site"] == "UNKNOWN"
    assert document["order_writes"] == 0
    assert document["control_event_sha256"] == genesis
    assert document["control_revision"] == 1
    assert document["server_incarnation_sha256"] == roles.server_incarnation_sha256
    assert document["role_route_sha256"] == roles.role_route_sha256
    with pytest.raises(FileExistsError):
        source._publish(attempts[0], {**document, "order_writes": 1}, name=receipt_name)
    with source.storage._root_context(attempts[0], read_only=True) as directory:
        assert directory.read(receipt_name, 32768) == receipt_raw

    async with owner.connect() as connection:
        capture_id = (
            await connection.execute(
                text(
                    "SELECT DISTINCT capture_id FROM public.demo_account_capture_events"
                )
            )
        ).scalar_one()
        stored = (
            await connection.execute(
                text("""SELECT bundle_id, bundle_sha256, proof_envelope_sha256, bundle_raw
                        FROM public.public_runtime_raw_bundles_v1""")
            )
        ).one()
    # These original repositories open fresh restricted transactions from the
    # lab's original factories. Neither consumes the already-used source owner.
    journal = AccountCaptureJournalRepository(
        selected.writer_factory, clock=lambda: datetime.now(UTC)
    )
    chain = await journal.read_chain(
        LedgerScope(account_id=_STOPPED_SCOPE.account_id, settlement_currency="USDT"),
        capture_id,
    )
    assert tuple(
        entry.event.raw_body for entry in chain if entry.event.raw_body is not None
    ) == tuple(raw_expected)
    reference = observed.source_reference(chain)
    assert reference.plan_sha256 == document["plan_sha256"]
    assert reference.packet_sha256 == document["packet_sha256"]
    assert reference.head_sha256 == document["original_chain_sha256"]
    custody = RuntimeBundleCustodyRepository(selected.custody_factory)
    await custody.verify_deployment()
    retained = await custody.read_retained_bundle(
        bundle_id=stored.bundle_id,
        expected_sha256=stored.bundle_sha256,
        proof_envelope_sha256=stored.proof_envelope_sha256,
    )
    second_read = await custody.read_retained_bundle_by_pins(
        expected_sha256=stored.bundle_sha256,
        proof_envelope_sha256=stored.proof_envelope_sha256,
    )
    assert retained.bundle_raw == second_read.bundle_raw == stored.bundle_raw
    assert retained.readback_transaction_id != second_read.readback_transaction_id
    replay = current.replay_current_account_bundle_v4(
        retained.bundle_raw, expected_sha256=stored.bundle_sha256
    )
    assert replay.reference == reference
    assert type(replay.packet.plan) is capture.CurrentDemoAccountCapturePlanV7
    assert replay.packet.plan.expected_uid == _STOPPED_SCOPE.account_id
    assert replay.packet.plan.expected_main_uid == "730060"
    assert tuple(page.response_body for page in replay.packet.observations) == tuple(
        raw_expected
    )
    assert sha(replay.current_receipt_json) == document["current_source_receipt_sha256"]
    assert replay.account_complete is replay.execution_authority is False

    control = await source._observe_control(
        selected, _STOPPED_SCOPE, roles, profile=profiles.DB0058
    )
    assert control.control.event_sha256 == genesis
    assert control.control.state.emergency_stop is True
    assert control.control.state.arm_request_id is None
    async with owner.connect() as connection:
        writes = (
            await connection.execute(
                text("""SELECT (SELECT count(*) FROM public.qualification_reservations),
                               (SELECT count(*) FROM public.qualification_reservation_transitions),
                               (SELECT count(*) FROM public.qualification_submission_outcomes),
                               (SELECT count(*) FROM public.okx_demo_order_state),
                               (SELECT count(*) FROM public.okx_demo_algo_order_state)""")
            )
        ).one()
    assert tuple(writes) == (0, 0, 0, 0, 0)
