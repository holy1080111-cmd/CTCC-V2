"""Exercise the Live terminal output with typed receipts and inert I/O."""

import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from app.domain.source_primitives import canonical
from app.okx_live import owned_lifecycle_v1 as lifecycle
from app.okx_live import owned_qualification_v1 as qualification
from scripts import native_live_operator_v1 as cli

RUN_ONCE = (
    "--run-once",
    "--instrument",
    "BTC-USDT-SWAP",
    "--strategy",
    "trend_pullback",
    "--direction",
    "long",
)
REFUSAL = "NATIVE_LIVE_STOPPED_RECONCILIATION_REQUIRED=1"


def _receipt(status, *, reconciled):
    return lifecycle._new_receipt(
        SimpleNamespace(
            reservation_id="a" * 64,
            reservation_state="reconciled" if reconciled else "uncertain",
            proofs=(canonical({"outcome": status, "report_id": "synthetic-report"}),),
        ),
        {"emergency_stop": False, "disarmed": True},
        current_protection=status == "PROTECTED_HOLD",
    )


def _install_cli_contexts(monkeypatch, capsys, receipt, *, fail_at=None):
    events = []
    runtime_owner, qualification_owner, physical_handle = object(), object(), object()
    session = SimpleNamespace(
        challenge_data=canonical(
            {
                "instrument_id": "BTC-USDT-SWAP",
                "direction": "long",
                "caps": ["0.25", "0.25", "25", "25"],
                "challenge_id": "fixture",
                "arm_phrase": "fixture-arm",
                "clear_stop_phrase": "fixture-clear",
                "controlled_exit_phrase": "",
            }
        )
    )
    approved = asyncio.Event()

    def close(name):
        events.append(name)
        captured = capsys.readouterr()
        assert "LIVE_LIFECYCLE_OUTCOME=" not in captured.out
        assert "LIVE_HOLD_RELEASED=" not in captured.out
        assert captured.err == ""
        if name == fail_at:
            raise RuntimeError("private cleanup detail")

    @asynccontextmanager
    async def open_runtime():
        events.append("runtime_open")
        try:
            yield runtime_owner
        finally:
            close("runtime_closed")

    @asynccontextmanager
    async def open_session(owner, **_options):
        assert owner is runtime_owner
        events.append("session_open")
        try:
            yield session
        finally:
            close("session_stopped")

    async def read_line(prompt):
        return prompt.removesuffix("\n> ")

    def approve(**response):
        assert response == {
            "challenge_id": "fixture",
            "arm_phrase": "fixture-arm",
            "clear_stop_phrase": "fixture-clear",
            "controlled_exit_phrase": "",
        }
        approved.set()

    async def run_once(opened):
        assert opened is session
        await asyncio.wait_for(approved.wait(), timeout=1)
        events.append("worker_returned")
        return qualification_owner, physical_handle

    async def reconcile(owner, handle):
        assert owner is qualification_owner and handle is physical_handle
        events.append("receipt_returned")
        return receipt

    monkeypatch.setattr(cli.runtime, "configured_live_runtime_v1", open_runtime)
    monkeypatch.setattr(cli, "_read_human_line", read_line)
    monkeypatch.setattr(qualification, "open_live_operator_session_v1", open_session)
    monkeypatch.setattr(qualification, "signal_live_operator_approval_v1", approve)
    monkeypatch.setattr(qualification, "run_owned_live_operator_once_v1", run_once)
    monkeypatch.setattr(lifecycle, "reconcile_owned_live_postsubmit_v1", reconcile)
    return events


@pytest.mark.parametrize(
    ("status", "reconciled", "exit_code", "hold_released"),
    [
        ("ZERO_FILL_FLAT", True, 0, "1"),
        ("RECONCILED_FLAT", True, 0, "1"),
        ("ZERO_FILL_FLAT", False, 2, "0"),
        ("PROTECTED_HOLD", False, 2, "0"),
        ("UNCERTAIN", False, 2, "0"),
    ],
)
def test_cli_reports_typed_lifecycle_only_after_both_exits(
    monkeypatch, capsys, status, reconciled, exit_code, hold_released
):
    events = _install_cli_contexts(
        monkeypatch, capsys, _receipt(status, reconciled=reconciled)
    )

    assert cli.main(RUN_ONCE) == exit_code
    assert events == [
        "runtime_open",
        "session_open",
        "worker_returned",
        "receipt_returned",
        "session_stopped",
        "runtime_closed",
    ]
    assert capsys.readouterr().out.splitlines() == [
        f"LIVE_LIFECYCLE_OUTCOME={status}",
        f"LIVE_HOLD_RELEASED={hold_released}",
        "EXECUTION_AUTHORITY=0",
    ]


@pytest.mark.parametrize("fail_at", ["session_stopped", "runtime_closed"])
def test_cli_suppresses_terminal_output_on_late_cleanup_error(
    monkeypatch, capsys, fail_at
):
    events = _install_cli_contexts(
        monkeypatch,
        capsys,
        _receipt("ZERO_FILL_FLAT", reconciled=True),
        fail_at=fail_at,
    )

    assert cli.main(RUN_ONCE) == 2
    assert events[-3:] == ["receipt_returned", "session_stopped", "runtime_closed"]
    captured = capsys.readouterr()
    assert captured.out.splitlines() == [REFUSAL]
    assert captured.err == ""


def test_cli_refuses_saved_projection(monkeypatch, capsys):
    receipt = _receipt("ZERO_FILL_FLAT", reconciled=True)
    data = lifecycle.live_lifecycle_public_projection_v1(receipt)
    _install_cli_contexts(monkeypatch, capsys, data)

    assert cli.main(RUN_ONCE) == 2
    assert capsys.readouterr().out.splitlines() == [REFUSAL]


def test_default_cli_only_checks_configuration(monkeypatch, capsys):
    events = _install_cli_contexts(monkeypatch, capsys, None)

    assert cli.main([]) == 0
    assert events == ["runtime_open", "runtime_closed"]
    assert capsys.readouterr().out.splitlines() == [
        "NATIVE_LIVE_CONFIGURED=1",
        "LIVE_ARMED=0",
        "EXECUTION_AUTHORITY=0",
    ]
