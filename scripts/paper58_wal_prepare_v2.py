"""Prepare a quarantined, source-verified Paper PGDATA candidate for handoff.

The measured caller holds the operator lock, authenticates the Windows pending
Open and earlier completions, and selects the exact native sandbox. This
module does not start, repair, or replace the original data directory.
"""

import json
import os
import re
import socket
import stat
import sys
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path

SCRATCH = Path("/var/tmp")
ORIGIN_ALIAS = SCRATCH / "wal-prepare-origin-ro"
CANDIDATE_ALIAS = SCRATCH / "wal-prepare-candidate"
ORIGIN_RUNTIME = "wal-prepare-origin-control"
CANDIDATE_RUNTIME = "wal-prepare-replay"
_ID = re.compile(r"[a-f0-9]{32}", re.ASCII)
_NATIVE_SLOT = re.compile(
    rb"wal-handoff-([a-f0-9]{32})\.(?:intent|exchange|completed)\.json"
    rb"|wal-recovered-([a-f0-9]{32})"
)


class WalPrepareRefused(ValueError):
    """The source or quarantined copy did not establish the required evidence."""


@dataclass(frozen=True, slots=True)
class PreparedWalRecovery:
    target: object
    paper_checkpoint_sha256: str
    paper_rows_sha256: str
    system_sha256: str
    origin_control_sha256: str
    recovered_control_sha256: str
    redo_verified: bool
    clean_stop_marker_sha256: str | None
    original_unchanged: bool = field(default=True, init=False)
    execution_authority: bool = field(default=False, init=False)


def _need(condition):
    if not condition:
        raise WalPrepareRefused("paper_wal_prepare_refused") from None


def _sha(raw):
    return sha256(raw).hexdigest()


def _digest(value):
    return (
        type(value) is str
        and re.fullmatch(r"[a-f0-9]{64}", value, re.ASCII) is not None
    )


def _identity(info):
    return (info.st_dev, info.st_ino)


def _names(parent_fd):
    # Scan using a new open-file description, leaving the caller's directory
    # offset untouched. Only reserved WAL names participate in admission.
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NOATIME
    directory = os.open(b".", flags, dir_fd=parent_fd)
    try:
        slots = set()
        with os.scandir(directory) as entries:
            for index, entry in enumerate(entries, 1):
                _need(index <= 100000)
                name = os.fsencode(entry.name)
                if name.startswith((b"wal-handoff-", b"wal-recovered-")):
                    _need(
                        _NATIVE_SLOT.fullmatch(name) is not None and name not in slots
                    )
                    slots.add(name)
        return slots
    finally:
        os.close(directory)


def _prior_history(
    parent_fd, *, anchor, operation_id, completed_operations, expected_origin, api
):
    holder, journal, exchange = (
        api[key] for key in ("coordinator", "journal", "exchange")
    )
    _need(type(completed_operations) is tuple)
    _need(
        all(
            type(value) is str and _ID.fullmatch(value)
            for value in completed_operations
        )
    )
    _need(
        len(set(completed_operations)) == len(completed_operations)
        and operation_id not in completed_operations
    )
    _need(bool(completed_operations) == (expected_origin is not None))
    observed = _names(parent_fd)
    approved = set()
    previous_counter = 0
    latest_origin = None
    for operation in completed_operations:
        names = holder._names(operation)
        preserved = ("wal-recovered-" + operation).encode("ascii")
        approved.update((*names, preserved))
        _need(approved <= observed)
        intent = holder._read(parent_fd, names[0])
        terminal = holder._read(parent_fd, names[2])
        former_anchor = journal.WalHandoffAnchor(**json.loads(intent)["anchor"])
        state = journal.inspect_handoff(intent, terminal, anchor=former_anchor)
        _need(state.phase == journal.COMPLETED and state.operation_id == operation)
        _need(previous_counter < former_anchor.counter < anchor.counter)
        for field_name in (
            "sandbox",
            "descriptor_sha256",
            "system_sha256",
            "source_commit",
            "source_tree",
            "manifest_sha256",
            "package_identity_sha256",
        ):
            _need(getattr(former_anchor, field_name) == getattr(anchor, field_name))
        plan = holder._plan(exchange, former_anchor, state.target, operation)
        witness = exchange.verify_witness(parent_fd, plan=plan, witness_name=names[1])
        _need(json.loads(terminal)["observation"]["publication_sha256"] == witness)
        previous = os.stat(preserved, dir_fd=parent_fd, follow_symlinks=False)
        _need(
            stat.S_ISDIR(previous.st_mode) and stat.S_IMODE(previous.st_mode) == 0o700
        )
        _need((previous.st_uid, previous.st_gid) == (70, 70))
        _need(_identity(previous) == (state.target.origin_dev, state.target.origin_ino))
        current_origin = (state.target.origin_dev, state.target.origin_ino)
        _need(latest_origin is None or current_origin == latest_origin)
        latest_origin = (state.target.candidate_dev, state.target.candidate_ino)
        previous_counter = former_anchor.counter
    _need(observed == approved and latest_origin == expected_origin)
    return observed


def _runtime_admission(parent_fd, api):
    helper, exchange = api["helper"], api["exchange"]
    _need(helper.FIXTURE == SCRATCH and SCRATCH.resolve(strict=True) == SCRATCH)
    flags = os.ST_NOSUID | os.ST_NODEV | os.ST_NOEXEC | os.ST_NOATIME
    _need(os.statvfs(SCRATCH).f_flag & flags == flags)
    with helper.directory_fd(SCRATCH) as scratch:
        info = os.fstat(scratch)
        _need((info.st_uid, info.st_gid, stat.S_IMODE(info.st_mode)) == (0, 0, 0o700))
        _need(exchange._mount_id(scratch) != exchange._mount_id(parent_fd))
    for leaf in (
        ORIGIN_ALIAS,
        CANDIDATE_ALIAS,
        SCRATCH / (ORIGIN_RUNTIME + "-runtime"),
        SCRATCH / (ORIGIN_RUNTIME + "-rootfs"),
        SCRATCH / (CANDIDATE_RUNTIME + "-runtime"),
        SCRATCH / (CANDIDATE_RUNTIME + "-rootfs"),
    ):
        _need(not os.path.lexists(leaf))


def _observe_control(api, held, expected_system):
    helper, custody, control, clean = (
        api[key] for key in ("helper", "custody", "control", "clean_postmaster")
    )
    ORIGIN_ALIAS.mkdir(mode=0o700)
    custody._mount(held.bind_source, ORIGIN_ALIAS, None, 4096)
    custody._mount(None, ORIGIN_ALIAS, None, 4096 | 32 | 1 | 2 | 4 | 8 | 1024)
    _need(os.statvfs(ORIGIN_ALIAS).f_flag & os.ST_RDONLY != 0)
    with helper.directory_fd(ORIGIN_ALIAS) as alias:
        held.verify_bound(alias)
        _, rootfs, common = helper.stage_runtime(
            custody, helper.IMAGE_ROOT, ORIGIN_RUNTIME, ORIGIN_ALIAS
        )
        _need(os.statvfs(rootfs / "run/data").f_flag & os.ST_RDONLY != 0)
        raw = custody._run_image(helper.CONTROL, common, 5)
        observed = control._read_fields(raw)["Database cluster state"]
        if observed == control.DIRTY_PRIMARY:
            prior = control.admit_dirty_primary(
                raw, expected_system_sha256=expected_system
            )
        else:
            _need(observed == control.CLEAN_SHUTDOWN)
            prior = clean.admit_clean_shutdown(
                control, raw, expected_system_sha256=expected_system
            )
        held.verify_bound(alias)
    return prior, raw


def _marker_sha(api, directory):
    mount_id = api["exchange"]._mount_id
    return api["clean_postmaster"].observe_postmaster_marker(
        directory, expected_mount_id=mount_id(directory), mount_id=mount_id
    )


def _replay(api, candidate_fd, prior, *, clean_marker):
    helper, custody, app, control, clean = (
        api[key]
        for key in ("helper", "custody", "app_fixture", "control", "clean_postmaster")
    )
    CANDIDATE_ALIAS.mkdir(mode=0o700)
    custody._mount(f"/proc/self/fd/{candidate_fd}", CANDIDATE_ALIAS, None, 4096)
    _need(os.path.samestat(CANDIDATE_ALIAS.lstat(), os.fstat(candidate_fd)))
    runtime, rootfs, common = helper.stage_runtime(
        custody, helper.IMAGE_ROOT, CANDIDATE_RUNTIME, CANDIDATE_ALIAS
    )
    # Do not start a cluster with stored autoconfiguration. Startup options
    # are the reviewed stock, no-listener settings on a disposable alias.
    helper.no_active_auto_conf(custody, CANDIDATE_ALIAS)
    _need(os.path.samestat((rootfs / "run/data").lstat(), os.fstat(candidate_fd)))
    if clean_marker is not None:
        _need(_marker_sha(api, candidate_fd) == clean_marker)
    with helper.held_server(
        app._LocalAppHba(custody), runtime, rootfs, read_only=True
    ) as (server, session):
        raw_state = helper.sql(
            custody,
            session,
            "SELECT pg_catalog.pg_is_in_recovery(),pg_catalog.current_setting('transaction_read_only'),"
            "(SELECT system_identifier::text FROM pg_catalog.pg_control_system())",
        )
        fields = raw_state.strip().split("|")
        _need(
            len(fields) == 3
            and fields[:2] == ["f", "on"]
            and fields[2].isascii()
            and fields[2].isdecimal()
        )
        _need(_sha(fields[2].encode("ascii")) == prior.system_sha256)
        first = app.app_ledger(api, session)
        second = app.app_ledger(api, session)
        _need(
            type(first) is tuple
            and len(first) == 2
            and all(_digest(value) for value in first)
        )
        _need(first == second)
        if clean_marker is not None:
            _need(type(server.pid) is int and server.pid > 1 and server.poll() is None)
            _need(custody._stop_held(server) == "FAST_SHUTDOWN_0")
    raw_control = custody._run_image(helper.CONTROL, common, 5)
    log = custody._private_bytes(runtime / "server.private.log", 128000)
    if clean_marker is not None:
        stopped = clean.verify_clean_clone(
            control,
            raw_control,
            prior=prior,
            log=log,
            candidate_fd=candidate_fd,
            expected_postmaster_pid=server.pid,
        )
    else:
        stopped = control.verify_clean_shutdown(raw_control, prior=prior)
        _need(
            all(
                text in log
                for text in (
                    b"automatic recovery in progress",
                    b"redo starts at ",
                    b"redo done at ",
                )
            )
        )
    _need(
        stopped.cluster_state == control.CLEAN_SHUTDOWN
        and stopped.system_sha256 == prior.system_sha256
    )
    return first, raw_control, _sha(log) if clean_marker is not None else None


def prepare_pgdata_recovery(
    parent_fd,
    lock_fd,
    *,
    anchor,
    operation_id,
    api,
    expected_origin=None,
    completed_operations=(),
):
    """Qualify a held dirty source or clean source with a complete residual marker."""
    try:
        _need(sys.platform == "linux" and os.geteuid() == os.getegid() == 0)
        _need(socket.if_nameindex() == [(1, "lo")])
        holder, journal, exchange, selector, copy = (
            api[key]
            for key in ("coordinator", "journal", "exchange", "selector", "copy_tool")
        )
        journal._validate_anchor(anchor)
        _need(type(operation_id) is str and _ID.fullmatch(operation_id))
        if expected_origin is not None:
            _need(type(expected_origin) is tuple and len(expected_origin) == 2)
            _need(all(type(value) is int for value in expected_origin))
        exchange._lock_identity_verified(parent_fd, lock_fd)
        marker = (anchor.system_sha256 + "\n").encode("ascii")
        _need(holder._read(parent_fd, b"system.sha256") == marker)
        prior_slots = _prior_history(
            parent_fd,
            anchor=anchor,
            operation_id=operation_id,
            completed_operations=completed_operations,
            expected_origin=expected_origin,
            api=api,
        )
        _runtime_admission(parent_fd, api)
        data = os.stat(b"data", dir_fd=parent_fd, follow_symlinks=False)
        origin_id = _identity(data)
        _need(expected_origin is None or origin_id == expected_origin)
        candidate_name = ("wal-recovered-" + operation_id).encode("ascii")
        with selector.hold_selected_pgdata(
            parent_fd,
            lock_fd,
            expected=exchange.DirectoryIdentity(*origin_id),
            exchange=exchange,
        ) as held:
            original = copy.inspect_cold_pgdata(held.fd)
            prior, original_control = _observe_control(api, held, anchor.system_sha256)
            clean_marker = None
            if prior.cluster_state == api["control"].CLEAN_SHUTDOWN:
                clean_marker = _marker_sha(api, held.fd)
                markers = [
                    entry
                    for entry in original.entries
                    if entry.relative_path == b"postmaster.pid"
                ]
                _need(
                    len(markers) == 1
                    and markers[0].kind == "file"
                    and markers[0].sha256 == clean_marker
                )
            _need(copy.inspect_cold_pgdata(held.fd) == original)
            _need(
                _names(parent_fd) == prior_slots
                and holder._read(parent_fd, b"system.sha256") == marker
            )
            held.recheck()
            os.mkdir(candidate_name, 0o700, dir_fd=parent_fd)
            os.fsync(parent_fd)
            with exchange._directory(parent_fd, candidate_name) as candidate:
                _need(exchange._mount_id(candidate) == exchange._mount_id(parent_fd))
                os.fchown(candidate, 70, 70)
                os.fchmod(candidate, 0o700)
                _need(
                    os.path.samestat(
                        os.fstat(candidate),
                        os.stat(
                            candidate_name, dir_fd=parent_fd, follow_symlinks=False
                        ),
                    )
                )
                os.fsync(candidate)
                copied = copy.copy_cold_pgdata(held.fd, candidate)
                _need(
                    copied.source_before == original and copied.source_after == original
                )
                ledger, recovered_control, clean_log = _replay(
                    api, candidate, prior, clean_marker=clean_marker
                )
                recovered = copy.inspect_cold_pgdata(candidate)
                _need(recovered.tree_sha256 != original.tree_sha256)
                _need(
                    os.path.samestat(
                        os.fstat(candidate),
                        os.stat(
                            candidate_name, dir_fd=parent_fd, follow_symlinks=False
                        ),
                    )
                )
                _need(copy.inspect_cold_pgdata(held.fd) == original)
                if clean_marker is not None:
                    _need(_marker_sha(api, held.fd) == clean_marker)
                held.recheck()
            _need(_names(parent_fd) == prior_slots | {candidate_name})
            _need(holder._read(parent_fd, b"system.sha256") == marker)
        control_before, control_after = (
            _sha(original_control.stdout),
            _sha(recovered_control.stdout),
        )
        qualified = {
            "descriptor_sha256": anchor.descriptor_sha256,
            "pending_open_sha256": anchor.pending_open_sha256,
            "operation_id": operation_id,
            "system_sha256": anchor.system_sha256,
            "origin_sha256": original.tree_sha256,
            "candidate_sha256": recovered.tree_sha256,
            "origin_control_sha256": control_before,
            "recovered_control_sha256": control_after,
            "paper_checkpoint_sha256": ledger[0],
            "paper_rows_sha256": ledger[1],
        }
        if clean_marker is not None:
            _need(_digest(clean_log))
            qualified.update(
                recovery_kind="clean_shutdown_residual_postmaster",
                original_postmaster_sha256=clean_marker,
                clean_start_stop_log_sha256=clean_log,
            )
        qualification = _sha(
            json.dumps(qualified, sort_keys=True, separators=(",", ":")).encode("ascii")
        )
        target = journal.WalHandoffTarget(
            original.tree_sha256,
            recovered.tree_sha256,
            original.device,
            original.inode,
            recovered.device,
            recovered.inode,
            qualification,
        )
        return PreparedWalRecovery(
            target,
            *ledger,
            anchor.system_sha256,
            control_before,
            control_after,
            clean_marker is None,
            clean_marker,
        )
    except Exception:  # noqa: BLE001 - No local paths or database evidence in errors.
        raise WalPrepareRefused("paper_wal_prepare_refused") from None
