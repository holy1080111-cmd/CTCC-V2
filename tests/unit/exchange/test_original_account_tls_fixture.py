"""Real controlled loopback TLS cleanup, never an OKX/account acceptance.

Uses the same reviewed ephemeral certificate/OpenSSL fixture and its existing
platform profiles. No external peer, system trust store, API key or order IO.
"""

from __future__ import annotations

import asyncio
import ssl
import time

import httpx
import pytest

from app.config.settings import Settings
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_qualification import account_time_probe
from tests.original_account_tls_fixture import (
    shared_history_original_tls_contexts as shared_history_original_tls_contexts,  # noqa: PLC0414 - explicit reviewed fixture.
)
from tests.original_account_tls_fixture import (
    shared_history_original_tls_harness,
)
from tests.unit.test_qualification_account_capture import config
from tests.unit.test_qualification_account_collector import credentials

pytestmark = pytest.mark.asyncio


async def _connect_stalled_accepted_peer(state):
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(
            "127.0.0.1",
            state.loopback_port,
            ssl=state.client_context,
            server_hostname="openapi.okx.com",
            ssl_handshake_timeout=5,
        ),
        timeout=5,
    )
    await asyncio.wait_for(state.accepted.wait(), timeout=2)
    # The TLS handshake is real and complete, but no HTTP header is sent.
    # The fixture's actual accepted handler is now waiting on readuntil().
    tasks = state.handler_tasks()
    assert tasks and all(not task.done() for task in tasks)
    assert state.client_context.verify_mode == ssl.CERT_REQUIRED
    assert state.client_context.check_hostname is True
    assert state.server.is_serving()
    return reader, writer, tasks


async def _assert_actual_peer_closed(reader):
    try:
        assert await asyncio.wait_for(reader.read(1), timeout=2) == b""
    except (ConnectionError, ssl.SSLError):
        # A bounded forced abort is also an observed transport close, not an
        # inferred Boolean from the fixture. No further request is attempted.
        pass


async def _close_test_peer(writer):
    if writer is None:
        return
    writer.close()
    try:
        await asyncio.wait_for(writer.wait_closed(), timeout=2)
    except (ConnectionError, ssl.SSLError, TimeoutError):
        writer.transport.abort()


async def test_native_current_loopback_authenticates_selector_and_public_time(
    monkeypatch, shared_history_original_tls_contexts
):
    # Keep this TLS and HMAC test independent of the Windows precision probe.
    # Client and synthetic venue use the same monotonic test timeline.
    wall_start = time.time_ns() // 1_000_000 * 1_000_000 + 1
    monotonic_start = time.perf_counter_ns()
    request_start = None
    venue_reads = 0

    def stamp():
        elapsed = time.perf_counter_ns() - monotonic_start
        elapsed = elapsed // 1_000_000 * 1_000_000
        return {
            "utc_ns": wall_start + elapsed,
            "monotonic_ns": monotonic_start + elapsed,
        }

    def request_stamp():
        nonlocal request_start
        observed = stamp()
        if request_start is None:
            request_start = observed["utc_ns"]
        return observed

    def venue_time():
        # At receipt and the first post-receipt read the coarse timer can
        # still be on the request's fractional millisecond.
        nonlocal venue_reads
        assert request_start is not None
        venue_reads += 1
        return request_start if venue_reads <= 2 else stamp()["utc_ns"]

    monkeypatch.setattr(account_time_probe, "native_stamp", request_stamp)
    demo = credentials()
    client = OkxDemoPrivateRestClient(
        settings=Settings(
            _env_file=None,
            environment="production",
            okx_demo_enabled=True,
            okx_demo_api_key=demo.api_key,
            okx_demo_api_secret=demo.api_secret,
            okx_demo_api_passphrase=demo.passphrase,
            okx_demo_rest_base_url=account_time_probe.ORIGIN,
            okx_demo_read_max_retries=0,
        )
    )
    async with shared_history_original_tls_harness(
        monkeypatch,
        shared_history_original_tls_contexts,
        change=lambda stream, index, data: None,
        native_current=True,
    ) as state:
        state.script = [("account_config", [config()]), ("exchange_time", None)]
        with client.pinned_read_session():
            observed = await client.account_config_selector_v2()
        assert observed.data == (config(),)
        assert observed.account_complete is observed.execution_authority is False

        state.public_time_ns = venue_time
        plan = account_time_probe.AccountTimeProbePlanV1(created_ns=stamp()["utc_ns"])
        async with account_time_probe._new_client() as public:
            receipt, payload = await account_time_probe._fetch_time(public, plan)
        assert receipt.transport_origin == "owned_native_tls"
        measured = account_time_probe.verify_account_time(plan, receipt, payload)
        assert state.request_timing[0][1] is not None
        assert state.request_timing[1][1] is None
        assert state.request_timing[1][0] == receipt.request_start["utc_ns"] < measured
        assert venue_reads >= 3
        assert state.requests == [
            ("account_config", "/api/v5/account/config"),
            ("exchange_time", "/api/v5/public/time"),
        ]
        state.assert_closed()
    assert state.cleanup_checked and state.cleanup_assertions_passed


async def test_native_current_loopback_refuses_unexpected_destinations_before_network(
    monkeypatch, shared_history_original_tls_contexts
):
    async with shared_history_original_tls_harness(
        monkeypatch,
        shared_history_original_tls_contexts,
        change=lambda stream, index, data: None,
        native_current=True,
    ) as state:
        async with httpx.AsyncClient(trust_env=False) as client:
            with pytest.raises(AssertionError):
                await client.get("https://exchange.invalid/api/v5/public/time")
            with pytest.raises(AssertionError):
                await client.get(
                    f"https://127.0.0.1:{state.loopback_port}/api/v5/public/time"
                )
        assert not state.accepted.is_set()
        state.assert_closed()


@pytest.mark.parametrize(
    ("method", "target", "stream", "headers"),
    [
        ("POST", "/api/v5/trade/order", "account_config", {}),
        ("GET", "/api/v5/public/time", "exchange_time", {"x-simulated-trading": "1"}),
        (
            "GET",
            "/api/v5/account/config",
            "account_config",
            {"ok-access-sign": "bad-signature"},
        ),
    ],
)
async def test_native_current_loopback_refuses_unexpected_write_or_auth_headers(
    monkeypatch, shared_history_original_tls_contexts, method, target, stream, headers
):
    with pytest.raises(
        AssertionError, match="^controlled_local_TLS_cleanup_incomplete$"
    ):
        async with shared_history_original_tls_harness(
            monkeypatch,
            shared_history_original_tls_contexts,
            change=lambda stream, index, data: None,
            native_current=True,
        ) as state:
            state.script = [(stream, None)]
            if "ok-access-sign" in headers:
                demo = credentials()
                headers = {
                    **headers,
                    "ok-access-key": demo.api_key,
                    "ok-access-passphrase": demo.passphrase,
                    "ok-access-timestamp": "2026-01-01T00:00:00.000Z",
                    "x-simulated-trading": "1",
                }
            async with httpx.AsyncClient(trust_env=False) as client:
                with pytest.raises(httpx.TransportError):
                    await client.request(
                        method, account_time_probe.ORIGIN + target, headers=headers
                    )
            assert not state.requests and not state.request_timing
    assert state.cleanup_errors == ("controlled_local_TLS_cleanup_assertion_failed",)


async def test_stalled_accepted_tls_handler_is_cancelled_joined_and_peer_closed(
    monkeypatch, shared_history_original_tls_contexts
):
    writer = None
    try:
        with pytest.raises(RuntimeError, match="^synthetic_body_failure$"):
            async with shared_history_original_tls_harness(
                monkeypatch,
                shared_history_original_tls_contexts,
                change=lambda stream, index, data: None,
            ) as state:
                reader, writer, tasks = await _connect_stalled_accepted_peer(state)
                raise RuntimeError("synthetic_body_failure")
        await _assert_actual_peer_closed(reader)
        assert all(task.done() for task in tasks)
        assert state.handler_tasks() == () and not state.server.is_serving()
        assert state.cleanup_checked and state.cleanup_assertions_passed
        assert state.cleanup_errors == ()
        assert state.native_acceptance is state.execution_authority is False
    finally:
        await _close_test_peer(writer)


@pytest.mark.parametrize("fail_wait", (False, True))
async def test_cancelled_body_preserves_cancelled_error_and_closes_accepted_tls_peer(
    monkeypatch, shared_history_original_tls_contexts, fail_wait
):
    writer = None
    try:
        with pytest.raises(asyncio.CancelledError) as cancelled:
            async with shared_history_original_tls_harness(
                monkeypatch,
                shared_history_original_tls_contexts,
                change=lambda stream, index, data: None,
            ) as state:
                reader, writer, tasks = await _connect_stalled_accepted_peer(state)
                actual_wait_closed = state.server.wait_closed
                if fail_wait:

                    async def injected_wait_failure():
                        raise TimeoutError("synthetic_wait_failure_not_exported")

                    monkeypatch.setattr(
                        state.server, "wait_closed", injected_wait_failure
                    )
                # This is an actual task cancellation at an await boundary,
                # rather than a fabricated cleanup-state or error report.
                asyncio.current_task().cancel()
                await asyncio.sleep(0)
        await _assert_actual_peer_closed(reader)
        assert all(task.done() for task in tasks)
        assert state.handler_tasks() == () and not state.server.is_serving()
        assert state.cleanup_checked and state.cleanup_assertions_passed
        if fail_wait:
            await asyncio.wait_for(actual_wait_closed(), timeout=2)
            assert state.cleanup_errors == (
                "controlled_local_TLS_server_close_wait_failed",
            )
            assert cancelled.value.__notes__ == [
                "controlled_local_TLS_cleanup_incomplete; fixed diagnostic codes retained by test fixture"
            ]
        else:
            assert state.cleanup_errors == ()
    finally:
        await _close_test_peer(writer)


async def test_server_wait_failure_cannot_skip_handler_cleanup_or_final_assertions(
    monkeypatch, shared_history_original_tls_contexts
):
    writer = None
    try:
        with pytest.raises(
            AssertionError, match="^controlled_local_TLS_cleanup_incomplete$"
        ):
            async with shared_history_original_tls_harness(
                monkeypatch,
                shared_history_original_tls_contexts,
                change=lambda stream, index, data: None,
            ) as state:
                reader, writer, tasks = await _connect_stalled_accepted_peer(state)
                actual_wait_closed = state.server.wait_closed

                async def injected_wait_failure():
                    raise TimeoutError("synthetic_wait_failure_not_exported")

                # Only the wait observation is failed. Real cancellation,
                # handler joining, accepted writers and socket closure still run.
                monkeypatch.setattr(state.server, "wait_closed", injected_wait_failure)
        await _assert_actual_peer_closed(reader)
        await asyncio.wait_for(actual_wait_closed(), timeout=2)
        assert all(task.done() for task in tasks)
        assert state.handler_tasks() == () and not state.server.is_serving()
        assert state.cleanup_checked and state.cleanup_assertions_passed
        assert state.cleanup_errors == (
            "controlled_local_TLS_server_close_wait_failed",
        )
    finally:
        await _close_test_peer(writer)
