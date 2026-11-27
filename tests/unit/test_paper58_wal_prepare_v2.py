"""Mocked ordering checks for qualification before Paper PGDATA handoff."""

from contextlib import nullcontext
from hashlib import sha256
from os.path import samestat
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from scripts import paper58_wal_prepare_v2 as prepare

SYSTEM = sha256(b"123").hexdigest()
MARKER = "3" * 64
CHANGED = "4" * 64
LEDGER = ("5" * 64, "6" * 64)
CLEAN = "shut down"
DIRTY = "in production"
REDO_MARKERS = (
    b"automatic recovery in progress",
    b"redo starts at ",
    b"redo done at ",
)


@pytest.mark.parametrize(
    ("inventory_marker", "observed_marker"),
    [(None, None), (MARKER, CHANGED), (None, MARKER)],
    ids=["missing", "changed-since-inventory", "appeared-after-inventory"],
)
def test_unproven_source_marker_refuses_before_allocating_candidate(
    monkeypatch, inventory_marker, observed_marker
):
    root, lock, data = 11, 12, 13
    anchor = SimpleNamespace(system_sha256=SYSTEM)
    held = SimpleNamespace(fd=data, recheck=Mock())
    entries = (
        (
            SimpleNamespace(
                relative_path=b"postmaster.pid", kind="file", sha256=inventory_marker
            ),
        )
        if inventory_marker is not None
        else ()
    )
    copy = Mock()
    copy.inspect_cold_pgdata.return_value = SimpleNamespace(entries=entries)
    journal, exchange, coordinator, selector, clean = (Mock() for _ in range(5))
    coordinator._read.return_value = (SYSTEM + "\n").encode("ascii")
    selector.hold_selected_pgdata.return_value = nullcontext(held)
    exchange._mount_id.return_value = 20
    observe_marker = clean.observe_postmaster_marker
    if observed_marker is None:
        observe_marker.side_effect = ValueError("test marker absent")
    else:
        observe_marker.return_value = observed_marker
    fake_os = SimpleNamespace(
        geteuid=lambda: 0,
        getegid=lambda: 0,
        stat=Mock(return_value=SimpleNamespace(st_dev=21, st_ino=22)),
        mkdir=Mock(),
        fsync=Mock(),
    )
    observe_control = Mock(
        return_value=(SimpleNamespace(cluster_state=CLEAN), object())
    )
    monkeypatch.setattr(prepare, "os", fake_os)
    monkeypatch.setattr(prepare, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(
        prepare, "socket", SimpleNamespace(if_nameindex=lambda: [(1, "lo")])
    )
    monkeypatch.setattr(prepare, "_prior_history", Mock(return_value=set()))
    monkeypatch.setattr(prepare, "_runtime_admission", Mock())
    monkeypatch.setattr(prepare, "_observe_control", observe_control)
    api = {
        "coordinator": coordinator,
        "journal": journal,
        "exchange": exchange,
        "selector": selector,
        "copy_tool": copy,
        "control": SimpleNamespace(CLEAN_SHUTDOWN=CLEAN),
        "clean_postmaster": clean,
    }

    with pytest.raises(prepare.WalPrepareRefused, match="^paper_wal_prepare_refused$"):
        prepare.prepare_pgdata_recovery(
            root, lock, anchor=anchor, operation_id="a" * 32, api=api
        )

    exchange._lock_identity_verified.assert_called_once_with(root, lock)
    copy.inspect_cold_pgdata.assert_called_once_with(data)
    observe_control.assert_called_once_with(api, held, SYSTEM)
    observe_marker.assert_called_once_with(
        data, expected_mount_id=20, mount_id=exchange._mount_id
    )
    fake_os.mkdir.assert_not_called()
    fake_os.fsync.assert_not_called()
    exchange._directory.assert_not_called()
    copy.copy_cold_pgdata.assert_not_called()


@pytest.fixture
def replay(monkeypatch):
    fd, session = 23, object()
    server = SimpleNamespace(pid=61, poll=Mock(return_value=None))
    inode = SimpleNamespace(st_dev=24, st_ino=25)
    alias, staged_data = Mock(), Mock()
    alias.lstat.return_value = staged_data.lstat.return_value = inode
    runtime, rootfs = Mock(), Mock()
    rootfs.__truediv__ = Mock(return_value=staged_data)
    runtime.__truediv__ = Mock(return_value=object())
    custody, helper, app, control, clean, exchange = (Mock() for _ in range(6))
    control.CLEAN_SHUTDOWN = CLEAN
    prior = SimpleNamespace(cluster_state=CLEAN, system_sha256=SYSTEM)
    stopped = SimpleNamespace(cluster_state=CLEAN, system_sha256=SYSTEM)
    control.verify_clean_shutdown.return_value = stopped
    clean.verify_clean_clone.return_value = stopped
    clean.observe_postmaster_marker.return_value = MARKER
    exchange._mount_id.return_value = 20
    raw_control = SimpleNamespace(stdout=b"controlled synthetic response")
    custody._run_image.return_value = raw_control
    custody._private_bytes.return_value = b"stock clean startup / shutdown"
    custody._stop_held.return_value = "FAST_SHUTDOWN_0"
    common = object()
    helper.stage_runtime.return_value = runtime, rootfs, common
    helper.held_server.return_value = nullcontext((server, session))
    helper.sql.return_value = "f|on|123\n"
    app.app_ledger.side_effect = (LEDGER, LEDGER)
    monkeypatch.setattr(prepare, "CANDIDATE_ALIAS", alias)
    monkeypatch.setattr(
        prepare,
        "os",
        SimpleNamespace(
            path=SimpleNamespace(samestat=samestat), fstat=Mock(return_value=inode)
        ),
    )
    api = {
        "helper": helper,
        "custody": custody,
        "app_fixture": app,
        "control": control,
        "clean_postmaster": clean,
        "exchange": exchange,
    }
    return SimpleNamespace(
        api=api,
        fd=fd,
        session=session,
        server=server,
        staged_data=staged_data,
        helper=helper,
        app=app,
        control=control,
        clean=clean,
        custody=custody,
        prior=prior,
        raw_control=raw_control,
        common=common,
    )


@pytest.mark.parametrize("mismatch", ["staged-inode", "copied-marker"])
def test_unproven_copy_refuses_before_stock_server_start(replay, mismatch):
    if mismatch == "staged-inode":
        replay.staged_data.lstat.return_value = SimpleNamespace(st_dev=24, st_ino=26)
    else:
        replay.clean.observe_postmaster_marker.return_value = CHANGED
    with pytest.raises(prepare.WalPrepareRefused):
        prepare._replay(replay.api, replay.fd, replay.prior, clean_marker=MARKER)
    replay.helper.no_active_auto_conf.assert_called_once()
    replay.helper.held_server.assert_not_called()
    replay.clean.verify_clean_clone.assert_not_called()


@pytest.mark.parametrize("mismatch", ["session-writeable", "session-system", "ledger"])
def test_bad_candidate_readback_cannot_reach_clean_verification(replay, mismatch):
    if mismatch == "session-writeable":
        replay.helper.sql.return_value = "f|off|123"
    elif mismatch == "session-system":
        replay.helper.sql.return_value = "f|on|124"
    else:
        replay.app.app_ledger.side_effect = (LEDGER, (CHANGED, LEDGER[1]))

    with pytest.raises(prepare.WalPrepareRefused):
        prepare._replay(replay.api, replay.fd, replay.prior, clean_marker=MARKER)

    replay.helper.held_server.assert_called_once()
    replay.custody._stop_held.assert_not_called()
    replay.custody._run_image.assert_not_called()
    replay.clean.verify_clean_clone.assert_not_called()


@pytest.mark.parametrize("unverified", ["exited", "shutdown"])
def test_clean_copy_must_stop_owned_process_before_final_readback(replay, unverified):
    if unverified == "exited":
        replay.server.poll.return_value = 0
    else:
        replay.custody._stop_held.return_value = "FORCED_KILL_NOT_ACCEPTED"

    with pytest.raises(prepare.WalPrepareRefused):
        prepare._replay(replay.api, replay.fd, replay.prior, clean_marker=MARKER)

    assert replay.app.app_ledger.call_count == 2
    if unverified == "exited":
        replay.custody._stop_held.assert_not_called()
    else:
        replay.custody._stop_held.assert_called_once_with(replay.server)
    replay.custody._run_image.assert_not_called()
    replay.clean.verify_clean_clone.assert_not_called()


def test_clean_copy_needs_matching_ledger_and_exact_clean_log_and_control(replay):
    events = Mock()
    events.attach_mock(replay.clean.observe_postmaster_marker, "candidate_marker")
    events.attach_mock(replay.helper.held_server, "stock_server")
    events.attach_mock(replay.app.app_ledger, "app_ledger")
    events.attach_mock(replay.custody._stop_held, "stop_owned_server")
    events.attach_mock(replay.custody._run_image, "control")
    events.attach_mock(replay.custody._private_bytes, "log")
    events.attach_mock(replay.clean.verify_clean_clone, "verify_clean")
    log = replay.custody._private_bytes.return_value

    result = prepare._replay(replay.api, replay.fd, replay.prior, clean_marker=MARKER)

    assert result == (LEDGER, replay.raw_control, sha256(log).hexdigest())
    assert [entry[0] for entry in events.mock_calls] == [
        "candidate_marker",
        "stock_server",
        "app_ledger",
        "app_ledger",
        "stop_owned_server",
        "control",
        "log",
        "verify_clean",
    ]
    assert replay.helper.held_server.call_args.kwargs == {"read_only": True}
    replay.custody._stop_held.assert_called_once_with(replay.server)
    assert (
        replay.app.app_ledger.call_args_list == [call(replay.api, replay.session)] * 2
    )
    replay.custody._run_image.assert_called_once_with(
        replay.helper.CONTROL, replay.common, 5
    )
    replay.clean.verify_clean_clone.assert_called_once_with(
        replay.control,
        replay.raw_control,
        prior=replay.prior,
        log=log,
        candidate_fd=replay.fd,
        expected_postmaster_pid=replay.server.pid,
    )
    replay.control.verify_clean_shutdown.assert_not_called()


@pytest.mark.parametrize("field", ["cluster_state", "system_sha256"])
def test_clean_verifier_result_must_confirm_shut_down_exact_system(replay, field):
    setattr(replay.clean.verify_clean_clone.return_value, field, "unexpected")
    with pytest.raises(prepare.WalPrepareRefused):
        prepare._replay(replay.api, replay.fd, replay.prior, clean_marker=MARKER)
    replay.clean.verify_clean_clone.assert_called_once()


@pytest.mark.parametrize("absent", [None, *REDO_MARKERS])
def test_dirty_copy_still_requires_all_original_redo_log_markers(replay, absent):
    replay.prior.cluster_state = DIRTY
    replay.custody._private_bytes.return_value = b"\n".join(
        marker for marker in REDO_MARKERS if marker != absent
    )
    if absent is None:
        assert prepare._replay(
            replay.api, replay.fd, replay.prior, clean_marker=None
        ) == (
            LEDGER,
            replay.raw_control,
            None,
        )
    else:
        with pytest.raises(prepare.WalPrepareRefused):
            prepare._replay(replay.api, replay.fd, replay.prior, clean_marker=None)
    replay.control.verify_clean_shutdown.assert_called_once_with(
        replay.raw_control, prior=replay.prior
    )
    replay.custody._stop_held.assert_not_called()
    replay.clean.observe_postmaster_marker.assert_not_called()
    replay.clean.verify_clean_clone.assert_not_called()
