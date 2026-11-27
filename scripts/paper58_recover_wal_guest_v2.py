"""Run one native Paper WAL maintenance operation in the isolated broker."""

import base64
import hashlib
import json
import os
import re
import secrets
import socket
import sys
import traceback
from pathlib import Path
from types import ModuleType

SCHEMA = "ctcc.paper58.operator.wal_recovery_request.v1"
ROOT = Path("/root")
SCRATCH = Path("/var/tmp")
BASE_SHA256 = "476ca3d6f4972da35181949821868bfdf76a9fee315f4b27d99683c11ce25c03"
EXTENSION_PINS = {
    "clean_postmaster": "5999ccb210e896403f8586d1b3006e45bd996ec5bf268655d7398968d3ec6cc0",
    "prepare": "e9f9e17cb48e6070c015fe0155c28a8004b9e5afbc4db6f8809fe8bc8a671b52",
    "reconcile_guest": "b028c265ce7c9dba1e2a0be719017b65cdd49e5b8c75bc47573b73f35a569b1d",
    "archive": "2778441059ce1c16a1fe5c1bec75aa7e6c83077e350e01a35b65918f4dce4efb",
    "archive_wire": "5cb3462ba0c7790aa9fbf0ee0311f95a5634609076f39f0e2b16b1d4f8484eee",
    "app_fixture": "c893f784551ebff414bbb3541e0d0461c24f683c73502975d88e33799dfdf8f4",
}
PHASE = "environment"


def need(condition):
    if not condition:
        raise ValueError("paper_wal_recovery_guest_refused") from None


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def hex_value(value, width):
    return (
        type(value) is str
        and re.fullmatch(r"[a-f0-9]{" + str(width) + r"}", value) is not None
    )


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode("ascii")


def parse_line(raw):
    value = json.loads(raw)
    need(type(value) is dict and canonical(value) + b"\n" == raw)
    return value


def load(name, raw, expected):
    need(
        type(raw) is bytes
        and 0 < len(raw) <= 65536
        and hex_value(expected, 64)
        and sha(raw) == expected
    )
    module = ModuleType(name)
    sys.modules[name] = module
    module.__file__ = "/var/tmp/" + name + ".py"
    exec(compile(raw, module.__file__, "exec"), vars(module))  # noqa: S102 - Held exact module bytes.
    return module


def inputs():
    b64 = sys.stdin.buffer.readline(65537)
    need(0 < len(b64) <= 65536 and b64.endswith(b"\n"))
    base = load(
        "_paper_recover_wal_base",
        base64.b64decode(b64[:-1], validate=True),
        BASE_SHA256,
    )
    extra = sys.stdin.buffer.readline(393217)
    need(0 < len(extra) <= 393216 and sha(extra) == sys.argv[4])
    values = parse_line(extra)
    need(values.keys() == EXTENSION_PINS.keys())
    additions = {}
    for key, expected in EXTENSION_PINS.items():
        need(type(values[key]) is str)
        additions[key] = load(
            key, base64.b64decode(values[key], validate=True), expected
        )
    return base, base.measured_inputs() | additions


def send(transport, document):
    transport.send(canonical(document) + b"\n")


def _receive(transport, api, mode):
    raw = parse_line(transport.receive())
    fields = {"schema", "mode", "operation_id", "anchor"}
    extra_fields = (
        {"expected_origin", "completed_operations"}
        if mode == "recover"
        else {"fence_b64", "intent_b64"}
    )
    need(
        raw.keys() == fields | extra_fields
        and raw["schema"] == SCHEMA
        and raw["mode"] == mode
    )
    need(hex_value(raw["operation_id"], 32))
    anchor = api["journal"].WalHandoffAnchor(**raw["anchor"])
    api["journal"]._validate_anchor(anchor)
    return raw, anchor


def recover(transport, api, fd, lock, request, anchor):
    global PHASE
    PHASE = "admit_recovery_source"
    op = request["operation_id"]
    history = request["completed_operations"]
    need(
        type(history) is list
        and len(history) <= 10000
        and len(set(history)) == len(history)
    )
    need(all(hex_value(operation, 32) for operation in history) and op not in history)
    origin = request["expected_origin"]
    need(
        origin is None
        or (
            type(origin) is list
            and len(origin) == 2
            and all(type(x) is int and x > 0 for x in origin)
        )
    )
    prepared = api["prepare"].prepare_pgdata_recovery(
        fd,
        lock,
        anchor=anchor,
        operation_id=op,
        api=api,
        expected_origin=None if origin is None else tuple(origin),
        completed_operations=tuple(history),
    )
    PHASE = "fenced_handoff"
    borrowed = api["app_fixture"]._BorrowedCoordinator(
        api["coordinator"], api["exchange"], fd, lock
    )
    result = api["guest_bridge"].serve_native_handoff(
        fd,
        anchor=anchor,
        target=prepared.target,
        operation_id=op,
        native_stage=api["native_stage"],
        coordinator=borrowed,
        journal=api["journal"],
        exchange=api["exchange"],
        copy_tool=api["copy_tool"],
        fence=api["fence"],
        wire=api["wire"],
        transport=transport,
    )
    need(result.execution_authority is False)
    return {"status": "PAPER_NATIVE_WAL_HANDOFF_COMPLETE", "execution_authority": False}


def reconcile(transport, api, fd, lock, request, anchor):
    global PHASE
    PHASE = "reconcile_observed_layout"
    op = request["operation_id"]
    intent, fence_raw = (
        base64.b64decode(request[key], validate=True)
        for key in ("intent_b64", "fence_b64")
    )
    need(len(intent) <= 16384 and len(fence_raw) <= 16384)
    api["fence"].verify_wal_fence(
        fence_raw, intent, anchor=anchor, operation_id=op, journal=api["journal"]
    )
    challenge = secrets.token_hex(32)
    send(
        transport,
        {
            "status": "PAPER_WAL_RECONCILE_READY",
            "operation_id": op,
            "challenge": challenge,
            "execution_authority": False,
        },
    )
    result = api["reconcile_guest"].reconcile_guest(
        fd,
        lock,
        transport.receive(),
        anchor=anchor,
        operation_id=op,
        challenge=challenge,
        fixture_nonce=op,
        fence_raw=fence_raw,
        fence_sha256=sha(fence_raw),
        intent_sha256=sha(intent),
        coordinator=api["coordinator"],
        exchange=api["exchange"],
        journal=api["journal"],
        copy_tool=api["copy_tool"],
        fence=api["fence"],
        archive=api["archive"],
        archive_wire=api["archive_wire"],
    )
    need(result.execution_authority is False)
    for frame in result.frames:
        transport.send(frame)
    return {"status": result.status, "execution_authority": False}


def run():
    global PHASE
    need(
        sys.platform == "linux"
        and os.getpid() == 1
        and os.getuid() == os.geteuid() == 0
    )
    need(
        os.getgid() == os.getegid() == 0
        and os.uname().machine == "x86_64"
        and "microsoft" in os.uname().release.casefold()
    )
    need(sys.flags.isolated == sys.flags.no_site == sys.flags.dont_write_bytecode == 1)
    need(
        len(sys.argv) == 5
        and all(hex_value(sys.argv[index], 64) for index in (1, 2, 4))
    )
    mode = sys.argv[3]
    need(mode in ("recover", "reconcile"))
    need(
        os.environ
        == {"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C", "LC_ALL": "C"}
    )
    children = Path("/proc/self/task/1/children")
    need(socket.if_nameindex() == [(1, "lo")] and children.read_bytes().strip() == b"")
    os.umask(0o077)
    PHASE = "measured_components"
    base, api = inputs()
    custody, helper = api["custody"], api["helper"]
    need(
        helper.FIXTURE == base.FIXTURE == SCRATCH and ROOT.resolve(strict=True) == ROOT
    )
    if mode == "recover":
        PHASE = "isolated_stock_runtime"
        need(SCRATCH.resolve(strict=True) == SCRATCH)
        custody._mount(
            "tmpfs", SCRATCH, "tmpfs", 2 | 4 | 8 | 1024, "mode=0700,size=256m"
        )
        need(
            not any(SCRATCH.iterdir())
            and os.statvfs(SCRATCH).f_flag & os.ST_NOATIME != 0
        )
        inventory = SCRATCH / "pg-inventory.json"
        custody._write_private(inventory, api["inventory"], uid=0, gid=0)
        custody._verify_image(helper.IMAGE_ROOT, inventory)
    transport = base.WslTransport(api["wire"].MAX_FRAME)
    send(
        transport,
        {"status": "PAPER_WAL_GUEST_READY", "mode": mode, "execution_authority": False},
    )
    PHASE = "held_operator_root"
    request, anchor = _receive(transport, api, mode)
    parent = ROOT / ("ctcc-paper58-operator-" + anchor.sandbox)
    need(parent.resolve(strict=True) == parent)
    with (
        helper.directory_fd(parent) as fd,
        api["coordinator"]._operator_lock(fd) as lock,
    ):
        need(os.path.samestat(os.fstat(fd), parent.lstat()))
        need(
            api["coordinator"]._read(fd, b"system.sha256")
            == (anchor.system_sha256 + "\n").encode("ascii")
        )
        result = (
            recover(transport, api, fd, lock, request, anchor)
            if mode == "recover"
            else reconcile(transport, api, fd, lock, request, anchor)
        )
        need(os.path.samestat(os.fstat(fd), parent.lstat()))
    need(children.read_bytes().strip() == b"")
    return result


if __name__ == "__main__":
    try:
        outcome = run()
    except (Exception, KeyboardInterrupt) as error:  # noqa: BLE001 - Emit bounded code coordinates, never ledger data.
        context = error.__context__ or error
        site = [
            [frame.name, frame.lineno]
            for frame in traceback.extract_tb(context.__traceback__)[-3:]
            if re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]{0,63}", frame.name)
        ]
        sys.stderr.buffer.write(
            canonical(
                {
                    "status": "REFUSED",
                    "phase": PHASE,
                    "site": site,
                    "execution_authority": False,
                }
            )
            + b"\n"
        )
        raise SystemExit(2) from None
    sys.stderr.buffer.write(canonical(outcome) + b"\n")
