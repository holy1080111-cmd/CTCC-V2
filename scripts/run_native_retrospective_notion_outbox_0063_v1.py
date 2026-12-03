"""Explicit stopped DB0063 delivery of already projected v60 reports.

The worker never prepares a report, changes an order, or starts with trading
credentials. Existing durable outbox uncertainty rules still own retries.
"""

from __future__ import annotations

import asyncio
import signal
import sys
import threading

from app.config.settings import get_settings
from app.trade_evidence import native_current58_reporting_v1 as reporting
from app.trade_evidence.runtime import Retrospective63NotionOutboxRuntime
from scripts.run_native_retrospective_notion_outbox_0060_v1 import _once, _serve


def main(argv: tuple[str, ...] | None = None) -> int:
    args = tuple(sys.argv[1:]) if argv is None else argv
    if type(args) is not tuple or args not in ((), ("--once",)):
        return 2
    try:
        settings = get_settings()
        reporting.require_retrospective63_reporting_settings_v1(settings, delivery=True)
        reporting._source_manifest()
        runtime = Retrospective63NotionOutboxRuntime(settings)
        if args == ("--once",):
            return asyncio.run(_once(runtime))

        stopped = threading.Event()
        previous = signal.getsignal(signal.SIGTERM)

        def request_stop(_signum, _frame):
            stopped.set()

        signal.signal(signal.SIGTERM, request_stop)
        try:
            return asyncio.run(_serve(runtime, stopped))
        finally:
            signal.signal(signal.SIGTERM, previous)
    except KeyboardInterrupt:
        return 130
    except Exception:  # noqa: BLE001 -- no private SQL, token or path in output.
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
