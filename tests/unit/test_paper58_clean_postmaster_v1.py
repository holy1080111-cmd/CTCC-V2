from __future__ import annotations

import hashlib
import stat
from dataclasses import dataclass, replace
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from scripts import paper58_clean_postmaster_v1 as subject

PIDFILE = (
    b"617\n/run/data\n1795781489\n15443\n/run/socket\n\n 15443014         0\nready   \n"
)
LOG_LINES = (
    b"2026-11-27 12:00:00.128 UTC [9] LOG:  database system was shut down at 2026-11-27 11:45:15 UTC\n",
    b"2026-11-27 12:00:00.349 UTC [5] LOG:  database system is ready to accept connections\n",
    b"2026-11-27 12:00:00.498 UTC [5] LOG:  received fast shutdown request\n",
    b"2026-11-27 12:00:00.592 UTC [5] LOG:  database system is shut down\n",
)
SYSTEM_SHA = "e" * 64
PROBING = (
    b"2026-11-27 12:00:00.137 UTC [21] FATAL:  the database system is starting up\n"
)


@pytest.fixture
def native_os(monkeypatch):
    directory = SimpleNamespace(st_mode=stat.S_IFDIR | 0o700)
    marker = SimpleNamespace(
        st_mode=stat.S_IFREG | 0o600,
        st_uid=70,
        st_gid=70,
        st_nlink=1,
        st_size=len(PIDFILE),
        st_dev=17,
        st_ino=913,
        st_mtime_ns=23,
        st_ctime_ns=24,
    )
    native = SimpleNamespace(
        O_RDONLY=0,
        O_NOFOLLOW=1,
        O_NONBLOCK=2,
        O_CLOEXEC=4,
        O_NOATIME=8,
        fstat=Mock(side_effect={7: directory, 11: marker}.__getitem__),
        open=Mock(return_value=11),
        close=Mock(),
        stat=Mock(return_value=marker),
        pread=Mock(return_value=PIDFILE),
    )
    monkeypatch.setattr(subject, "os", native)
    return native, marker


def test_postmaster_marker_custody_and_digest(native_os):
    native, _ = native_os
    result = subject.observe_postmaster_marker(
        7, expected_mount_id=4, mount_id=lambda _: 4
    )
    assert result == hashlib.sha256(PIDFILE).hexdigest()
    native.open.assert_called_once_with(b"postmaster.pid", 15, dir_fd=7)
    native.stat.assert_called_with(b"postmaster.pid", dir_fd=7, follow_symlinks=False)
    assert native.stat.call_count == 2
    native.pread.assert_called_once_with(11, 4097, 0)
    native.close.assert_called_once_with(11)


def test_named_replacement_and_other_mount_are_refused(native_os):
    native, marker = native_os
    replacement = SimpleNamespace(**(vars(marker) | {"st_ino": 714}))
    native.stat.side_effect = [marker, replacement]
    with pytest.raises(subject.CleanPostmasterRefused):
        subject.observe_postmaster_marker(7, expected_mount_id=4, mount_id=lambda _: 4)
    native.close.assert_called_once_with(11)
    native.stat.side_effect = None
    native.pread.reset_mock()
    with pytest.raises(subject.CleanPostmasterRefused):
        subject.observe_postmaster_marker(
            7, expected_mount_id=4, mount_id={7: 4, 11: 9}.__getitem__
        )
    native.pread.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("st_mode", stat.S_IFLNK | 0o600),
        ("st_mode", stat.S_IFREG | 0o640),
        ("st_uid", 0),
        ("st_gid", 0),
        ("st_nlink", 2),
        ("st_size", 4097),
    ],
)
def test_wrong_marker_identity_denies_before_contents(native_os, field, value):
    native, marker = native_os
    setattr(marker, field, value)
    with pytest.raises(subject.CleanPostmasterRefused):
        subject.observe_postmaster_marker(7, expected_mount_id=4, mount_id=lambda _: 4)
    native.pread.assert_not_called()


def test_measured_loopback_and_stopping_marker_are_supported():
    subject._validate_marker(
        PIDFILE.replace(b"\n\n", b"\n127.0.0.1\n").replace(b"ready   ", b"stopping")
    )


@pytest.mark.parametrize(
    "raw",
    [
        PIDFILE[:-1],
        PIDFILE + b"\n",
        PIDFILE.replace(b"617\n", b"-617\n"),
        PIDFILE.replace(b"617\n", b"2147483648\n"),
        PIDFILE.replace(b"1795781489", b"0"),
        PIDFILE.replace(b"15443\n", b"5432\n"),
        PIDFILE.replace(b"/run/data", b"/tmp/other"),
        PIDFILE.replace(b"/run/socket", b"/tmp/socket"),
        PIDFILE.replace(b"\n\n", b"\n0.0.0.0\n"),
        PIDFILE.replace(b" 15443014", b"  15443014"),
        PIDFILE.replace(b" 15443014", b"18446744073709551616"),
        PIDFILE.replace(b"ready   ", b"ready"),
        PIDFILE.replace(b"ready   ", b"starting"),
    ],
)
def test_marker_requires_complete_stock_shape(raw):
    with pytest.raises(subject.CleanPostmasterRefused):
        subject._validate_marker(raw)


@dataclass(frozen=True)
class ControlState:
    pg_control_version: int = 1700
    catalog_version: int = 202406281
    system_sha256: str = SYSTEM_SHA
    cluster_state: str = "shut down"
    checkpoint_lsn: str = "0/10"
    redo_lsn: str = "0/10"
    checkpoint_timeline: int = 1
    previous_checkpoint_timeline: int = 1


@pytest.fixture
def control():
    def parse(result, *, required_state, expected_system_sha256):
        if (result.cluster_state, result.system_sha256) != (
            required_state,
            expected_system_sha256,
        ):
            raise ValueError("stock_control_refused")
        return result

    return SimpleNamespace(
        CLEAN_SHUTDOWN="shut down",
        PG_CONTROL_VERSION=1700,
        CATALOG_VERSION=202406281,
        WalControlState=ControlState,
        _parse=Mock(side_effect=parse),
        _lsn_number=lambda value: int(value.split("/")[1], 16),
    )


def test_clean_clone_continuity_and_absent_marker(control, native_os):
    native, _ = native_os
    native.stat.side_effect = FileNotFoundError
    initial = ControlState()
    after = replace(initial, checkpoint_lsn="0/12", redo_lsn="0/12")
    assert (
        subject.admit_clean_shutdown(
            control, initial, expected_system_sha256=SYSTEM_SHA
        )
        == initial
    )
    assert (
        subject.verify_clean_clone(
            control,
            after,
            prior=initial,
            log=b"".join(LOG_LINES),
            candidate_fd=7,
            expected_postmaster_pid=5,
        )
        == after
    )
    control._parse.assert_called_with(
        after, required_state="shut down", expected_system_sha256=SYSTEM_SHA
    )
    native.stat.assert_called_once_with(
        b"postmaster.pid", dir_fd=7, follow_symlinks=False
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"cluster_state": "in production"},
        {"checkpoint_timeline": 2, "previous_checkpoint_timeline": 2},
        {"system_sha256": "f" * 64},
        {"checkpoint_lsn": "0/F"},
        {"redo_lsn": "0/F"},
    ],
)
def test_wrong_clean_clone_control_denies_before_marker(control, native_os, changes):
    native, _ = native_os
    with pytest.raises(ValueError):
        subject.verify_clean_clone(
            control,
            replace(ControlState(), **changes),
            prior=ControlState(),
            log=b"".join(LOG_LINES),
            candidate_fd=7,
            expected_postmaster_pid=5,
        )
    native.stat.assert_not_called()


@pytest.mark.parametrize(
    "log",
    [
        b"".join(LOG_LINES[:2] + LOG_LINES[3:]),
        b"".join(LOG_LINES[:2] + LOG_LINES[3:] + LOG_LINES[2:3]),
        b"".join(LOG_LINES + LOG_LINES[1:2]),
        b"".join(LOG_LINES).replace(b"[5] LOG:  received", b"[23] LOG:  received"),
        b"".join(LOG_LINES).replace(
            b"ready to accept connections", b"ready to accept read-only connections"
        ),
        b"".join(LOG_LINES)
        + b"2026-11-27 12:00:00.137 UTC [9] LOG:  redo is not required\n",
        b"".join(LOG_LINES)
        + b"2026-11-27 12:00:00.137 UTC [9] LOG:  redo starts at 0/14\n",
        b"".join(LOG_LINES)
        + b"2026-11-27 12:00:00.700 UTC [5] FATAL:  unexpected fatal message\n",
        b"".join(LOG_LINES[:2]) + PROBING + b"".join(LOG_LINES[2:]),
    ],
)
def test_clean_clone_requires_one_ordered_native_log(log):
    with pytest.raises(subject.CleanPostmasterRefused):
        subject._verify_clean_log(log, expected_postmaster_pid=5)


def test_stock_readiness_probe_can_be_refused_before_startup_finishes():
    log = LOG_LINES[0] + PROBING + b"".join(LOG_LINES[1:])
    subject._verify_clean_log(log, expected_postmaster_pid=5)


@pytest.mark.parametrize("pid", [0, -5, 6, 2**31, "5", True])
def test_clean_log_requires_the_actual_owned_postmaster(pid):
    with pytest.raises(subject.CleanPostmasterRefused):
        subject._verify_clean_log(b"".join(LOG_LINES), expected_postmaster_pid=pid)


def test_clean_clone_refuses_when_candidate_pidfile_remains(control, native_os):
    native, marker = native_os
    marker.st_mode = stat.S_IFLNK | 0o600
    with pytest.raises(subject.CleanPostmasterRefused, match="marker_present"):
        subject.verify_clean_clone(
            control,
            ControlState(),
            prior=ControlState(),
            log=b"".join(LOG_LINES),
            candidate_fd=7,
            expected_postmaster_pid=5,
        )
    native.stat.assert_called_once_with(
        b"postmaster.pid", dir_fd=7, follow_symlinks=False
    )
