"""Evidence readers for a clean PostgreSQL stop with a retained Paper PID file.

The caller holds exclusive custody of the stopped cluster and owns the cloned
server lifecycle. These readers never signal a PID or change either cluster.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat

_MARKER = b"postmaster.pid"
_MARKER_LIMIT = 4096
_LOG_LIMIT = 128000
_LOG_ENTRY = re.compile(
    rb"[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3} "
    rb"[!-~]+ \[([1-9][0-9]{0,9})\] ([A-Z0-9]+):  (.*)"
)
_STARTED_CLEAN = b"database system was shut down at "
_READY = b"database system is ready to accept connections"
_FAST_STOP = b"received fast shutdown request"
_STOPPED = b"database system is shut down"
_RECOVERY_MESSAGES = (
    b"automatic recovery in progress",
    b"archive recovery",
    b"crash recovery",
    b"recovery target",
    b"standby mode",
    b"consistent recovery state reached",
    b"ready to accept read-only connections",
    b"database system was interrupted",
    b"database system shutdown was interrupted",
    b"database system was shut down in recovery",
    b"redo starts at ",
    b"redo done at ",
    b"redo is not required",
)


class CleanPostmasterRefused(ValueError):
    """The clean-stop evidence was missing, malformed or inconsistent."""


def _need(condition):
    if not condition:
        raise CleanPostmasterRefused("paper58_clean_postmaster_refused")


def _positive_integer(raw, maximum):
    _need(re.fullmatch(rb"[1-9][0-9]*", raw) is not None)
    _need(len(raw) <= len(str(maximum)))
    return 0 < int(raw) <= maximum


def _validate_marker(raw):
    _need(type(raw) is bytes and 0 < len(raw) <= _MARKER_LIMIT)
    _need(raw.endswith(b"\n"))
    lines = raw[:-1].split(b"\n")
    _need(len(lines) == 8)
    pid, data, epoch, port, unix_socket, listen, shared_memory, status = lines
    _need(_positive_integer(pid, (1 << 31) - 1))
    _need(_positive_integer(epoch, (1 << 63) - 1))
    _need((data, port, unix_socket) == (b"/run/data", b"15443", b"/run/socket"))
    _need(listen in (b"", b"127.0.0.1"))
    shared = re.fullmatch(rb" *([0-9]{1,20}) +([0-9]{1,20})", shared_memory)
    _need(shared is not None)
    key, segment = (int(value) for value in shared.groups())
    _need(key < 1 << 64 and segment < 1 << 64)
    _need(shared_memory == f"{key:9d} {segment:9d}".encode("ascii"))
    # PostgreSQL pads PM_STATUS_READY to the same width as PM_STATUS_STOPPING.
    _need(status in (b"ready   ", b"stopping"))


def _marker_identity(info):
    _need(stat.S_ISREG(info.st_mode))
    _need(
        (info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode), info.st_nlink)
        == (70, 70, 0o600, 1)
    )
    _need(0 < info.st_size <= _MARKER_LIMIT)
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def observe_postmaster_marker(held_fd, *, expected_mount_id, mount_id) -> str:
    """Return the exact bounded marker digest from an already held Linux PGDATA."""
    _need(type(expected_mount_id) is int and expected_mount_id > 0)
    try:
        _need(stat.S_ISDIR(os.fstat(held_fd).st_mode))
        _need(mount_id(held_fd) == expected_mount_id)
        flags = (
            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOATIME
        )
        marker_fd = os.open(_MARKER, flags, dir_fd=held_fd)
        try:
            before = _marker_identity(os.fstat(marker_fd))
            _need(
                _marker_identity(
                    os.stat(_MARKER, dir_fd=held_fd, follow_symlinks=False)
                )
                == before
            )
            _need(mount_id(marker_fd) == expected_mount_id)
            raw = os.pread(marker_fd, _MARKER_LIMIT + 1, 0)
            _need(len(raw) == before[2])
            _validate_marker(raw)
            _need(_marker_identity(os.fstat(marker_fd)) == before)
            _need(
                _marker_identity(
                    os.stat(_MARKER, dir_fd=held_fd, follow_symlinks=False)
                )
                == before
            )
            _need(mount_id(marker_fd) == mount_id(held_fd) == expected_mount_id)
        finally:
            os.close(marker_fd)
    except (AttributeError, OSError):
        raise CleanPostmasterRefused(
            "paper58_clean_postmaster_marker_unavailable"
        ) from None
    return hashlib.sha256(raw).hexdigest()


def admit_clean_shutdown(control, raw, *, expected_system_sha256):
    """Admit the pinned stock control readback for an ordinary stopped primary."""
    return control._parse(
        raw,
        required_state=control.CLEAN_SHUTDOWN,
        expected_system_sha256=expected_system_sha256,
    )


def _verify_clean_log(log, *, expected_postmaster_pid):
    _need(
        type(expected_postmaster_pid) is int and 0 < expected_postmaster_pid < 1 << 31
    )
    owner = str(expected_postmaster_pid).encode("ascii")
    _need(type(log) is bytes and 0 < len(log) <= _LOG_LIMIT)
    _need(log.endswith(b"\n") and b"\r" not in log and b"\0" not in log)
    _need(not any(phrase in log for phrase in _RECOVERY_MESSAGES))
    matches = []
    ready_seen = False
    for line in log[:-1].split(b"\n"):
        parsed = _LOG_ENTRY.fullmatch(line)
        if parsed is None:
            continue
        pid, level, message = parsed.groups()
        _need(level != b"PANIC")
        if level == b"FATAL":
            # The stock readiness probe may connect before startup finishes.
            _need(not ready_seen and message == b"the database system is starting up")
        if level == b"LOG" and message == _READY:
            ready_seen = True
        if level == b"LOG" and (
            message.startswith(_STARTED_CLEAN)
            or message in (_READY, _FAST_STOP, _STOPPED)
        ):
            if message.startswith(_STARTED_CLEAN):
                _need(bool(message[len(_STARTED_CLEAN) :].strip()))
                message = _STARTED_CLEAN
            matches.append((pid, message))
    _need(
        tuple(message for _, message in matches)
        == (_STARTED_CLEAN, _READY, _FAST_STOP, _STOPPED)
    )
    _need(matches[1][0] == matches[2][0] == matches[3][0] == owner)


def _require_marker_absent(candidate_fd):
    try:
        _need(stat.S_ISDIR(os.fstat(candidate_fd).st_mode))
        try:
            os.stat(_MARKER, dir_fd=candidate_fd, follow_symlinks=False)
        except FileNotFoundError:
            return
    except OSError:
        raise CleanPostmasterRefused(
            "paper58_clean_postmaster_marker_unavailable"
        ) from None
    raise CleanPostmasterRefused("paper58_clean_postmaster_marker_present")


def verify_clean_clone(
    control, raw, *, prior, log, candidate_fd, expected_postmaster_pid
):
    """Check a stopped clone against its pre-start control and stock server log."""
    _need(
        type(prior) is control.WalControlState
        and prior.cluster_state == control.CLEAN_SHUTDOWN
    )
    _need(
        (prior.pg_control_version, prior.catalog_version)
        == (control.PG_CONTROL_VERSION, control.CATALOG_VERSION)
    )
    state = admit_clean_shutdown(
        control, raw, expected_system_sha256=prior.system_sha256
    )
    _need(
        (state.checkpoint_timeline, state.previous_checkpoint_timeline)
        == (prior.checkpoint_timeline, prior.previous_checkpoint_timeline)
    )
    _need(
        control._lsn_number(state.checkpoint_lsn)
        >= control._lsn_number(prior.checkpoint_lsn)
    )
    _need(control._lsn_number(state.redo_lsn) >= control._lsn_number(prior.redo_lsn))
    _verify_clean_log(log, expected_postmaster_pid=expected_postmaster_pid)
    _require_marker_absent(candidate_fd)
    return state
