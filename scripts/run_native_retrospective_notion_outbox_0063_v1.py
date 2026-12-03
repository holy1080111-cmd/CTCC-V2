"""Explicit stopped DB0063 delivery of already projected v60 reports.

The worker never prepares a report, changes an order, or starts with trading
credentials. Existing durable outbox uncertainty rules still own retries.
"""

from __future__ import annotations

import asyncio
import os
import signal
import sys
import threading
from contextlib import ExitStack
from pathlib import Path

from scripts import windows_tool_0058_v1 as package


async def _check_database_roles(reporting):
    cap = await reporting.acquire_retrospective63_reporting_v1()
    await reporting.close_retrospective63_reporting_v1(cap)


def _run_worker(runtime, *, once):
    from scripts.run_native_retrospective_notion_outbox_0060_v1 import _once, _serve

    if once:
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


def main(argv=None) -> int:
    parser = package.PrivateParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--profile", type=Path)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true")
    action.add_argument("--once", action="store_true")
    action.add_argument("--serve", action="store_true")
    args = parser.parse_args(argv)
    try:
        from app.config.settings import get_settings
        from app.config.windows_tool_profile_0058_v1 import (
            ENVIRONMENT_NAME,
            REPORT63_MODE,
            report63_profile_scope,
            verify_report63_paths,
        )
        from scripts.launch_windows_tool_0058_v1 import configure_process, runtime_lock

        with ExitStack() as scope:
            if args.profile is not None:
                scope.enter_context(report63_profile_scope())
                document = configure_process(
                    args.profile.absolute(), expected_mode=REPORT63_MODE
                )
                root = Path(document["package_root"])
                package.need(
                    Path(sys.executable).resolve()
                    == root / "runtime/Scripts/python.exe"
                    and Path(sys.prefix).resolve() == root / "runtime"
                )
                package.verify_dependencies(root)
                scope.enter_context(runtime_lock(root))
            else:
                package.need(
                    sys.platform != "win32" and ENVIRONMENT_NAME not in os.environ
                )

            from app.trade_evidence import native_current58_reporting_v1 as reporting

            settings = get_settings()
            reporting.require_retrospective63_reporting_settings_v1(
                settings, delivery=True
            )
            reporting._source_manifest()
            if args.check:
                verify_report63_paths(settings)
                asyncio.run(_check_database_roles(reporting))
                print(
                    '{"status":"REPORTING_DB0063_ROLES_VERIFIED","execution_authority":false}'
                )
                return 0
            from app.trade_evidence.runtime import Retrospective63NotionOutboxRuntime

            return _run_worker(
                Retrospective63NotionOutboxRuntime(settings), once=args.once
            )
    except KeyboardInterrupt:
        return 130
    except Exception:  # noqa: BLE001 -- no private SQL, token or path in output.
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
