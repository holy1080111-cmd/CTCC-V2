"""Launch the admitted local Paper container without provisioning at boot."""

from __future__ import annotations

import json
import os

_FALSE = (
    "CTCC_NATIVE_ONLY_LIFESPAN_V1",
    "CTCC_NATIVE_DEMO_MANUAL_LIFESPAN_0056_V1",
    "AUTO_TRADE",
    "LIVE_TRADING",
    "OKX_WS_ENABLED",
    "PAPER_AUTO_TICKS",
    "PAPER_AUTO_EXECUTION",
    "OKX_DEMO_ENABLED",
    "OKX_DEMO_ALLOW_ORDER_WRITES",
    "OKX_DEMO_AUTO_EXECUTION",
    "OKX_DEMO_AUTO_RECONCILE_ON_START",
    "OKX_DEMO_OBSERVABILITY_ENABLED",
    "OKX_DEMO_SOAK_ENABLED",
    "OKX_DEMO_SOAK_ALLOW_EXECUTE",
    "OKX_DEMO_CONTINUOUS_SESSION_ENABLED",
    "OKX_LIVE_ENABLED",
    "OKX_LIVE_ALLOW_ORDER_WRITES",
    "OKX_LIVE_AUTO_EXECUTION",
    "OKX_LIVE_AUTO_RECONCILE_ON_START",
    "NOTION_OUTBOX_ENABLED",
    "SUBMISSION_OUTBOX_ENABLED",
)
_PRIVATE_ENV = (
    "API_TOKEN",
    "DATABASE_URL",
    "NOTION_API_TOKEN",
    "CTCC_WINDOWS_TOOL_CONFIG_FILE",
    "CTCC_NATIVE_LIVE_RUNTIME_CONFIG_FILE",
)


class ContainerStartupRefused(RuntimeError):
    """Fixed refusal codes contain no operator configuration values."""


def _require_closed_mode() -> None:
    mode = os.environ.get("CTCC_CONTAINER_MODE_V1")
    if mode is None or mode == "":
        raise ContainerStartupRefused("container_mode_required")
    if mode != "persistent_paper":
        raise ContainerStartupRefused("container_mode_unsupported")
    required = {
        "ENVIRONMENT": "production",
        "TRADING_MODE": "analysis_only",
        "WEB_CONCURRENCY": "1",
        "CTCC_LOCAL_ANALYSIS_ONLY_V1": "true",
        "PAPER_PERSISTENCE_ENABLED": "true",
    }
    if (
        any(os.environ.get(name) != value for name, value in required.items())
        or any(os.environ.get(name) != "false" for name in _FALSE)
        or any(os.environ.get(name) for name in _PRIVATE_ENV)
        or any(
            value and name not in _FALSE
            for name, value in os.environ.items()
            if name.startswith(("OKX_", "NOTION_OUTBOX_", "SUBMISSION_OUTBOX_"))
        )
    ):
        raise ContainerStartupRefused("container_configuration_refused")


def main() -> int:
    try:
        _require_closed_mode()
        from scripts.run_paper58_container_v1 import (
            Paper58ContainerRefused,
            serve_paper58_container_v1,
        )

        try:
            serve_paper58_container_v1()
        except Paper58ContainerRefused as error:
            raise ContainerStartupRefused(str(error)) from None
    except ContainerStartupRefused as error:
        print(json.dumps({"status": "REFUSED", "code": str(error)}, sort_keys=True))
        return 78
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
