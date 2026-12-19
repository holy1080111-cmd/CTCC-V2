from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal
from time import get_clock_info

from websockets.asyncio.client import connect
from websockets.protocol import State

from app.config.settings import Settings
from app.domain.realtime import RealtimeStatus
from app.exchange.okx.ws_parser import OkxWsParseError, parse_public_message

logger = logging.getLogger(__name__)
EventHandler = Callable[[dict], Awaitable[object]]


class _DirectConnect(connect):
    def process_redirect(self, exc):
        return exc


def _is_current_ticker(
    event: dict, *, connected_at: datetime, received_at: datetime
) -> bool:
    timestamp = event["exchange_timestamp"]
    if timestamp is None or not connected_at <= timestamp <= received_at:
        return False
    prices = (event["last"], event["bid"], event["ask"])
    return (
        all(
            isinstance(price, Decimal) and price.is_finite() and price > 0
            for price in prices
        )
        and event["bid"] <= event["ask"]
    )


async def _wait_for_reconnect(stop: asyncio.Event, delay: float) -> None:
    loop = asyncio.get_running_loop()
    started_at = loop.time()
    timeout = delay
    while True:
        try:
            await asyncio.wait_for(stop.wait(), timeout=timeout)
            return
        except TimeoutError:
            remaining = delay - (loop.time() - started_at)
            if remaining <= 0:
                return
            # A timer can fire early. Wait across a clock tick without spinning.
            timeout = max(remaining, 2 * get_clock_info("monotonic").resolution)


class OkxPublicWebSocket:
    """Resilient OKX public WebSocket consumer.

    It uses public channels only and never authenticates or submits orders.
    """

    CHANNELS = (
        "tickers",
        "mark-price",
        "funding-rate",
        "open-interest",
        "trades",
        "books5",
    )

    def __init__(self, settings: Settings, handler: EventHandler) -> None:
        self.settings = settings
        self.handler = handler
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._connected = False
        self._connection_count = 0
        self._reconnect_count = 0
        self._message_count = 0
        self._parse_error_count = 0
        self._last_connected_at: datetime | None = None
        self._last_message_at: datetime | None = None
        self._last_error: str | None = None

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    def subscription_args(self) -> list[dict[str, str]]:
        return [
            {"channel": channel, "instId": symbol}
            for symbol in self.settings.okx_ws_symbol_list
            for channel in self.CHANNELS
        ]

    def status(self) -> RealtimeStatus:
        return RealtimeStatus(
            enabled=self.settings.okx_ws_enabled,
            running=self.running,
            connected=self._connected,
            endpoint=self.settings.okx_ws_public_url,
            symbols=self.settings.okx_ws_symbol_list,
            connection_count=self._connection_count,
            reconnect_count=self._reconnect_count,
            message_count=self._message_count,
            parse_error_count=self._parse_error_count,
            last_connected_at=self._last_connected_at,
            last_message_at=self._last_message_at,
            last_error=self._last_error,
            paper_auto_ticks=self.settings.paper_auto_ticks,
        )

    async def start(self) -> None:
        if self.running:
            return
        self._stop = asyncio.Event()
        self._task = asyncio.create_task(self._run(), name="okx-public-websocket")

    async def stop(self) -> None:
        self._stop.set()
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        self._connected = False

    async def _run(self) -> None:
        maximum_delay = self.settings.okx_ws_reconnect_max_seconds
        initial_delay = min(
            self.settings.okx_ws_reconnect_initial_seconds, maximum_delay
        )
        delay = initial_delay
        first_attempt = True
        while not self._stop.is_set():
            try:
                async with asyncio.timeout(
                    self.settings.okx_ws_connect_timeout_seconds
                ):
                    websocket_context = _DirectConnect(
                        self.settings.okx_ws_public_url,
                        proxy=None,
                        ping_interval=20,
                        ping_timeout=self.settings.okx_ws_ping_timeout_seconds,
                        close_timeout=5,
                        max_size=self.settings.okx_ws_max_message_size,
                    )
                    websocket = await websocket_context.__aenter__()
                try:
                    self._connection_count += 1
                    if not first_attempt:
                        self._reconnect_count += 1
                    first_attempt = False
                    connected_at = datetime.now(UTC)
                    self._last_connected_at = connected_at
                    subscriptions = self.subscription_args()
                    await websocket.send(
                        json.dumps({"op": "subscribe", "args": subscriptions})
                    )
                    await self._consume(
                        websocket,
                        connected_at=connected_at,
                        requested={
                            (argument["channel"], argument["instId"])
                            for argument in subscriptions
                        },
                    )
                finally:
                    if self._connected:
                        delay = initial_delay
                    self._connected = False
                    await websocket_context.__aexit__(None, None, None)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - Remote transport errors stay redacted.
                self._connected = False
                self._last_error = "websocket_disconnected"
                logger.warning("okx_ws_disconnected retry_in=%s", delay)
                await _wait_for_reconnect(self._stop, delay)
                delay = min(delay * 2, maximum_delay)

    async def _consume(
        self, websocket, *, connected_at: datetime, requested: set[tuple[str, str]]
    ) -> None:
        while not self._stop.is_set():
            try:
                raw = await asyncio.wait_for(
                    websocket.recv(),
                    timeout=self.settings.okx_ws_receive_timeout_seconds,
                )
            except TimeoutError:
                await websocket.send("ping")
                raw = await asyncio.wait_for(
                    websocket.recv(), timeout=self.settings.okx_ws_ping_timeout_seconds
                )
            if raw == "pong":
                continue
            received_at = datetime.now(UTC)
            self._last_message_at = received_at
            self._message_count += 1
            try:
                payload = json.loads(raw)
                if not isinstance(payload, dict):
                    raise OkxWsParseError("invalid public message")
                for event in parse_public_message(payload):
                    if (event["channel"], event["symbol"]) not in requested:
                        continue
                    is_ticker = event["channel"] == "tickers"
                    if is_ticker and not _is_current_ticker(
                        event, connected_at=connected_at, received_at=received_at
                    ):
                        continue
                    await self.handler(event)
                    if is_ticker and websocket.state is State.OPEN:
                        self._connected = True
                        self._last_error = None
            except (
                json.JSONDecodeError,
                OkxWsParseError,
                TypeError,
                ValueError,
            ):
                self._parse_error_count += 1
                self._last_error = "websocket_invalid_message"
                logger.warning("okx_ws_parse_error")
