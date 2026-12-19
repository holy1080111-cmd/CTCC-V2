import asyncio
import json
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from types import SimpleNamespace

import pytest
from websockets.asyncio.server import serve

from app.config.settings import Settings
from app.exchange.okx import public_ws
from app.exchange.okx.public_ws import OkxPublicWebSocket


async def _handler(_event):
    return None


def test_subscription_args_are_complete() -> None:
    settings = Settings(_env_file=None, okx_ws_symbols="BTC-USDT-SWAP")
    client = OkxPublicWebSocket(settings, _handler)
    args = client.subscription_args()
    channels = {item["channel"] for item in args}
    assert channels == {
        "tickers",
        "mark-price",
        "funding-rate",
        "open-interest",
        "trades",
        "books5",
    }
    assert all(item["instId"] == "BTC-USDT-SWAP" for item in args)


@pytest.mark.asyncio
async def test_reconnect_wait_honors_elapsed_time_after_an_early_timeout(monkeypatch):
    elapsed = 0.0
    early_and_late = iter((0.093, 0.125))
    timeouts = []

    async def wait_for(waiter, *, timeout):
        nonlocal elapsed
        waiter.close()
        timeouts.append(timeout)
        elapsed = next(early_and_late)
        raise TimeoutError

    loop = SimpleNamespace(time=lambda: elapsed)
    monkeypatch.setattr(
        public_ws,
        "asyncio",
        SimpleNamespace(get_running_loop=lambda: loop, wait_for=wait_for),
    )
    await public_ws._wait_for_reconnect(asyncio.Event(), 0.1)

    assert len(timeouts) == 2
    assert timeouts[0] == 0.1
    assert timeouts[1] >= 0.1 - 0.093


def _ticker(*, symbol="BTC-USDT-SWAP", source=None, bid="100", ask="101"):
    source = datetime.now(UTC) if source is None else source
    milliseconds = (source - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(
        milliseconds=1
    )
    return json.dumps(
        {
            "arg": {"channel": "tickers", "instId": symbol},
            "data": [
                {
                    "ts": str(milliseconds),
                    "last": "100.50",
                    "bidPx": bid,
                    "askPx": ask,
                }
            ],
        }
    )


async def _wait_status(client, predicate):
    async with asyncio.timeout(5):
        while not predicate(client.status()):
            await asyncio.sleep(0.005)


async def _send_current_ticker(connection, client):
    connected_at = client.status().last_connected_at
    assert connected_at is not None
    # Wait until a whole millisecond can represent a post-handshake timestamp.
    send_after = connected_at + timedelta(milliseconds=1)
    async with asyncio.timeout(5):
        while (source := datetime.now(UTC)) < send_after:
            await asyncio.sleep(0.001)
    await connection.send(_ticker(source=source))


@pytest.mark.asyncio
async def test_real_loopback_disconnect_preserves_backoff_and_requires_new_ticker(
    caplog,
):
    loop = asyncio.get_running_loop()
    sessions = asyncio.Queue()
    handled = []

    async def server(connection):
        subscription = json.loads(await connection.recv())
        await sessions.put((loop.time(), connection, subscription))
        await connection.wait_closed()

    async def handler(event):
        handled.append(event)

    async with serve(server, "127.0.0.1", 0) as websocket_server:
        port = websocket_server.sockets[0].getsockname()[1]
        initial_delay = 0.1
        settings = Settings(
            _env_file=None,
            okx_ws_enabled=True,
            okx_ws_symbols="BTC-USDT-SWAP",
            okx_ws_public_url=f"ws://127.0.0.1:{port}/ws/v5/public",
            okx_ws_reconnect_initial_seconds=initial_delay,
        )
        client = OkxPublicWebSocket(settings, handler)
        subscription = {"op": "subscribe", "args": client.subscription_args()}
        await client.start()
        try:
            _, first, first_subscription = await asyncio.wait_for(sessions.get(), 5)
            assert first_subscription == subscription
            assert not client.status().connected
            await first.send(
                json.dumps({"event": "subscribe", "arg": subscription["args"][0]})
            )
            await first.send(
                json.dumps({"event": "error", "msg": "synthetic remote diagnostic"})
            )
            await first.send(_ticker(symbol="ETH-USDT-SWAP"))
            await _wait_status(client, lambda state: state.message_count == 3)
            assert not client.status().connected and handled == []
            assert client.status().parse_error_count == 1
            assert "synthetic remote diagnostic" not in caplog.text

            await _send_current_ticker(first, client)
            await _wait_status(client, lambda state: state.connected)
            assert client.status().last_error is None
            assert len(handled) == 1

            clean_closed_at = loop.time()
            await first.close()
            second_at, second, second_subscription = await asyncio.wait_for(
                sessions.get(), 5
            )
            assert second_at - clean_closed_at >= initial_delay
            assert second_subscription == subscription
            assert not client.status().connected
            assert client.status().last_error == "websocket_disconnected"
            await second.send(_ticker(source=datetime.now(UTC) - timedelta(seconds=5)))
            await second.send(_ticker(source=datetime.now(UTC) + timedelta(seconds=5)))
            await second.send(_ticker(bid="102"))
            await _wait_status(client, lambda state: state.message_count == 7)
            assert not client.status().connected and len(handled) == 1

            aborted_at = loop.time()
            second.transport.abort()
            third_at, third, third_subscription = await asyncio.wait_for(
                sessions.get(), 5
            )
            assert third_at - aborted_at >= initial_delay * 2
            assert third_subscription == subscription
            assert not client.status().connected
            await _send_current_ticker(third, client)
            await _wait_status(client, lambda state: state.connected)
            assert len(handled) == 2 and sessions.empty()
            status = client.status()
            assert status.connection_count == 3 and status.reconnect_count == 2
            assert status.last_error is None
        finally:
            await client.stop()
        assert not client.status().connected and not client.status().running


@pytest.mark.asyncio
async def test_real_loopback_redirect_does_not_contact_substitute():
    requests = []

    async def handler(connection):
        await connection.wait_closed()

    def observe(connection, request):
        requests.append(request.path)

    async with serve(handler, "127.0.0.1", 0, process_request=observe) as target:
        target_port = target.sockets[0].getsockname()[1]

        def redirect(connection, request):
            requests.append(request.path)
            response = connection.respond(HTTPStatus.TEMPORARY_REDIRECT, "")
            response.headers["Location"] = f"ws://127.0.0.1:{target_port}/replacement"
            return response

        async with serve(handler, "127.0.0.1", 0, process_request=redirect) as origin:
            port = origin.sockets[0].getsockname()[1]
            settings = Settings(
                _env_file=None,
                okx_ws_public_url=f"ws://127.0.0.1:{port}/configured",
                okx_ws_reconnect_initial_seconds=10,
            )
            client = OkxPublicWebSocket(settings, _handler)
            await client.start()
            try:
                await _wait_status(
                    client, lambda state: state.last_error == "websocket_disconnected"
                )
                assert client.status().connection_count == 0
                assert not client.status().connected
                assert requests == ["/configured"]
            finally:
                await client.stop()
