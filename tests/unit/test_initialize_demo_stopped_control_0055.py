"""DB0055 stopped-control admission and refusal, with no venue or DB writes."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from scripts import initialize_demo_stopped_control_0055 as subject
from scripts import native_owner_upgrade_0056_v1 as owner56


@pytest.fixture
def stopped_route(monkeypatch):
    selection = SimpleNamespace(scope_config=SimpleNamespace(expected_uid="730055"))
    entry = {"purpose_0056": None, "source_roles_0056": None, "factories": object()}
    result = ("stopped", "journal", {"armed": False})
    roles = AsyncMock(return_value=("roles", "owner"))
    create = AsyncMock(return_value=result)
    read = AsyncMock(return_value=result)
    monkeypatch.setattr(subject.selectors, "_record", lambda _: entry)
    monkeypatch.setattr(owner56, "_role_observation_v2", roles)
    monkeypatch.setattr(subject, "_create_once", create)
    monkeypatch.setattr(subject, "_readback", read)

    async def run(*, reconcile_only=False):
        return await subject._operate(
            object(), object(), selection, Mock(), reconcile_only=reconcile_only
        )

    return SimpleNamespace(run=run, create=create, read=read, roles=roles, entry=entry)


@pytest.mark.asyncio
@pytest.mark.parametrize("reconcile_only", [False, True])
async def test_only_new_stop_can_commit_and_both_paths_require_readback(
    stopped_route, reconcile_only
):
    receipt = await stopped_route.run(reconcile_only=reconcile_only)
    assert stopped_route.create.await_count == int(not reconcile_only)
    assert stopped_route.read.await_count == stopped_route.roles.await_count == 2
    assert receipt["commit_attempts"] == int(not reconcile_only)
    assert receipt["emergency_stop"] is True
    assert receipt["execution_authority"] is receipt["account_complete"] is False
    assert "730055" not in str(receipt)


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["wrong_purpose", "wrong_roles", "missing_role"])
async def test_wrong_profile_or_unverified_role_cannot_create(stopped_route, failure):
    if failure == "wrong_purpose":
        stopped_route.entry["purpose_0056"] = object()
    elif failure == "wrong_roles":
        stopped_route.entry["source_roles_0056"] = object()
    else:
        stopped_route.roles.side_effect = owner56.NativeOwnerUpgradeRefusal()
    with pytest.raises(owner56.NativeOwnerUpgradeRefusal):
        await stopped_route.run()
    stopped_route.create.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["changed_roles", "changed_state", "read_error"])
async def test_postcommit_failure_requires_reconciliation_without_retry(
    stopped_route, failure
):
    if failure == "changed_roles":
        stopped_route.roles.side_effect = [("roles", "owner"), ("roles", "new_owner")]
    elif failure == "changed_state":
        stopped_route.read.side_effect = [stopped_route.create.return_value, None]
    else:
        stopped_route.read.side_effect = OSError()
    with pytest.raises(owner56.NativeOwnerUpgradePostcommitIncomplete):
        await stopped_route.run()
    stopped_route.create.assert_awaited_once()


@pytest.mark.asyncio
async def test_commit_unknown_is_terminal(stopped_route):
    stopped_route.create.side_effect = owner56.NativeOwnerUpgradeCommitUnknown()
    with pytest.raises(owner56.NativeOwnerUpgradeCommitUnknown):
        await stopped_route.run()
    stopped_route.create.assert_awaited_once()
    stopped_route.read.assert_not_awaited()


def test_cli_rejects_ambiguous_action_and_untrusted_account_argument(
    capsys, monkeypatch
):
    run = AsyncMock()
    monkeypatch.setattr(subject, "_run", run)
    args = [
        "--reviewed-pins-file",
        "pins",
        "--reviewed-pins-sha256",
        "0" * 64,
        "--owner-dsn-file",
        "owner",
        "--ca-file",
        "ca",
        "--source-archive-file",
        "source",
        "--instrument",
        "BTC-USDT-SWAP",
    ]
    for extra in (
        [],
        ["--create-stopped-control-0055", "--reconcile-only"],
        ["--reconcile-only", "--uid", "730055"],
    ):
        assert subject.main(args + extra) == 1
        assert "730055" not in capsys.readouterr().out
    run.assert_not_awaited()
