"""Content-addressed private lifecycle bytes: no clobber, flush, separate readback.

Accepted files survive every later failure. POSIX flushes directory entries;
Windows promises flushed file/readback, never atomic power-loss directories.
"""

import os
import re
from pathlib import Path

from app.domain.source_primitives import canonical, decode, sha
from app.exchange.okx.live_account_config_custody_v1 import (
    _check_directory,
    _check_file,
)
from app.trade_evidence.native_private_root_v2 import (
    _open_new_windows_private_evidence_file,
    mkdir_private_evidence_child_v2,
)
from app.trade_evidence.storage import _read_fd, _WindowsDirectory, _write_fd
from app.trade_qualification.account_native_proof_storage import _root_context

_MAXIMUM = 12 * 1024 * 1024
_DOMAINS = ("raw", "submissions", "proofs", "position-continuity")
_LOCATORS = "position-locators"
_DIGEST = re.compile(r"[a-f0-9]{64}")
_ATTEMPT = re.compile(r"[a-f0-9]{32}")
_LEGACY_ATTEMPT_LIMIT = 4096


class LiveLifecycleCustodyError(ValueError):
    pass


def _need(condition):
    if condition is not True:
        raise LiveLifecycleCustodyError(
            "native_live_lifecycle_custody_unavailable"
        ) from None


def _read(directory, name, *, maximum=_MAXIMUM):
    if type(directory) is _WindowsDirectory:
        fd = directory.api.open_file(directory.path / name)
    else:
        fd = os.open(
            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory.fd
        )
    try:
        _check_file(directory, name, fd)
        raw = _read_fd(fd, maximum)
        _check_file(directory, name, fd)
        return raw
    finally:
        os.close(fd)


def publish_live_lifecycle_blob_v1(root, raw, *, domain):
    _need(type(raw) is bytes and domain in _DOMAINS)
    return _publish_named(root, raw, domain=domain, name=sha(raw) + ".json")


def _publish_named(root, raw, *, domain, name):
    _need(
        type(root) is type(Path())
        and root.is_absolute()
        and type(raw) is bytes
        and 0 < len(raw) <= _MAXIMUM
        and domain in (*_DOMAINS, _LOCATORS)
        and type(name) is str
        and name.endswith(".json")
        and _DIGEST.fullmatch(name[:-5]) is not None
    )
    with _root_context(root) as base:
        identity = _check_directory(base)
        if "live-lifecycle-v1" not in base.names():
            mkdir_private_evidence_child_v2(base, "live-lifecycle-v1")
        with base.child("live-lifecycle-v1") as lifecycle:
            _check_directory(lifecycle)
            if domain not in lifecycle.names():
                mkdir_private_evidence_child_v2(lifecycle, domain)
            with lifecycle.child(domain) as directory:
                child_identity = _check_directory(directory)
                if name in directory.names():
                    _need(_read(directory, name) == raw)
                elif type(directory) is _WindowsDirectory:
                    fd = _open_new_windows_private_evidence_file(directory, name)
                    try:
                        _check_file(directory, name, fd)
                        _write_fd(fd, raw)
                    finally:
                        os.close(fd)
                else:
                    directory.publish(name, raw)
    with (
        _root_context(root) as base,
        base.child("live-lifecycle-v1") as lifecycle,
        lifecycle.child(domain) as directory,
    ):
        _need(
            _check_directory(base) == identity
            and _check_directory(directory) == child_identity
        )
        _need(_read(directory, name) == raw)
    return root / "live-lifecycle-v1" / domain / name


def read_live_lifecycle_blob_v1(root, digest, *, domain):
    _need(
        type(root) is type(Path())
        and root.is_absolute()
        and domain in _DOMAINS
        and type(digest) is str
        and re.fullmatch(r"[a-f0-9]{64}", digest) is not None
    )
    name = digest + ".json"
    with (
        _root_context(root) as base,
        base.child("live-lifecycle-v1") as lifecycle,
        lifecycle.child(domain) as directory,
    ):
        _check_directory(base)
        _check_directory(lifecycle)
        _check_directory(directory)
        raw = _read(directory, name)
    _need(sha(raw) == digest)
    return raw


def _position_locator(reservation_id, intent_sha256, custody_sha256, attempt_id):
    _need(
        all(
            type(value) is str and _DIGEST.fullmatch(value) is not None
            for value in (reservation_id, intent_sha256, custody_sha256)
        )
        and type(attempt_id) is str
        and _ATTEMPT.fullmatch(attempt_id) is not None
    )
    return canonical(
        {
            "schema": "ctcc.native_live.original_position_locator.v1",
            "reservation_id": reservation_id,
            "intent_sha256": intent_sha256,
            "current_custody_sha256": custody_sha256,
            "attempt_id": attempt_id,
        }
    )


def publish_live_position_locator_v1(
    root, *, reservation_id, intent_sha256, custody_sha256, attempt_id
):
    """Index the signed proof's current-custody digest without granting authority."""
    raw = _position_locator(reservation_id, intent_sha256, custody_sha256, attempt_id)
    _publish_named(root, raw, domain=_LOCATORS, name=custody_sha256 + ".json")


def read_live_position_locator_v1(
    root, *, reservation_id, intent_sha256, custody_sha256
):
    """Return an archive name. Its source custody must be replayed independently."""
    _position_locator(reservation_id, intent_sha256, custody_sha256, "0" * 32)
    _need(type(root) is type(Path()) and root.is_absolute())
    name = custody_sha256 + ".json"
    with _root_context(root) as base:
        _check_directory(base)
        if "live-lifecycle-v1" not in base.names():
            return None
        with base.child("live-lifecycle-v1") as lifecycle:
            _check_directory(lifecycle)
            if _LOCATORS not in lifecycle.names():
                return None
            with lifecycle.child(_LOCATORS) as directory:
                _check_directory(directory)
                if name not in directory.names():
                    return None
                raw = _read(directory, name, maximum=2048)
    observed = decode(raw, maximum=2048)
    _need(type(observed) is dict)
    attempt = observed.get("attempt_id")
    _need(
        raw == _position_locator(reservation_id, intent_sha256, custody_sha256, attempt)
    )
    return attempt


def find_retained_live_current_attempt_v1(root, *, custody_sha256):
    """Bounded legacy lookup by the exact digest from an authenticated SQL proof."""
    _need(
        type(root) is type(Path())
        and root.is_absolute()
        and type(custody_sha256) is str
        and _DIGEST.fullmatch(custody_sha256) is not None
    )
    with _root_context(root) as directory:
        identity = _check_directory(directory)
        attempts = tuple(name for name in directory.names() if _ATTEMPT.fullmatch(name))
        _need(len(attempts) <= _LEGACY_ATTEMPT_LIMIT)
        matches = []
        for name in attempts:
            with directory.child(name) as attempt:
                _check_directory(attempt)
                if "custody.json" in attempt.names():
                    raw = _read(attempt, "custody.json", maximum=8192)
                    if sha(raw) == custody_sha256:
                        matches.append(name)
        _need(
            _check_directory(directory) == identity
            and len(matches) == 1
            and set(attempts)
            == {name for name in directory.names() if _ATTEMPT.fullmatch(name)}
        )
    return matches[0]
