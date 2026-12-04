"""Standalone DB0060 retrospective Notion outbox, default off and report only.

The historical API worker is not started here. The fixed source issuer and the
existing durable outbox own all source, delivery, retry and uncertainty checks.
This command has no profile, database or report selector arguments.
"""

from __future__ import annotations

import asyncio
import signal
import sys
import threading
from contextlib import ExitStack

from app.config.settings import get_settings
from app.trade_evidence import native_current58_reporting_v1 as reporting
from app.trade_evidence.runtime import Retrospective60NotionOutboxRuntime


async def _serve(runtime: Retrospective60NotionOutboxRuntime, stopped: threading.Event):
    await runtime.start()
    try:
        if runtime._thread is None:
            return 1
        while not stopped.is_set():
            if not runtime._thread.is_alive():
                return 1
            await asyncio.sleep(0.25)
    finally:
        await runtime.stop()
    return 0 if runtime.status == "stopped" else 1


async def _once(runtime: Retrospective60NotionOutboxRuntime):
    await runtime.tick()
    return int(
        runtime.status != "running"
        or runtime.last_code != "notion_outbox_pass_complete"
    )


def _run_worker(runtime: Retrospective60NotionOutboxRuntime, *, once: bool) -> int:
    if once:
        return asyncio.run(_once(runtime))
    stopped = threading.Event()

    def request_stop(_signum, _frame):
        stopped.set()

    with ExitStack() as signal_handlers:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous = signal.signal(signum, request_stop)
            signal_handlers.callback(signal.signal, signum, previous)
        return asyncio.run(_serve(runtime, stopped))


def main(argv: tuple[str, ...] | None = None) -> int:
    args = tuple(sys.argv[1:]) if argv is None else argv
    if type(args) is not tuple or args not in ((), ("--once",)):
        return 2
    try:
        settings = get_settings()
        reporting.require_retrospective60_reporting_settings_v1(settings, delivery=True)
        reporting._source_manifest()
        runtime = Retrospective60NotionOutboxRuntime(settings)
        return _run_worker(runtime, once=args == ("--once",))
    except KeyboardInterrupt:
        return 130
    except Exception:  # noqa: BLE001 -- Never print secrets, paths or remote errors.
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
