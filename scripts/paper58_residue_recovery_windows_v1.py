"""Compose the exact local Paper recovery controller with the residue guest."""

import argparse
import base64
import hashlib
import json
import os
import stat
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path, PureWindowsPath
from types import ModuleType

HERE = Path(__file__).resolve().parent
CONTROLLER_NAME = "paper_operator_wal_recovery_windows.py"
CONTROLLER_SHA = "d70187aa754e067bb8f6ad406af151075c6c1e91469a3623644cfb9891235646"
CONTROLLER_LIMIT = 65536
GUEST = HERE / "paper58_recover_wal_guest_v2.py"
GUEST_SHA = "448962ef1dbc9bf0fe3ea023fa3ed3f09eb34cb0b5af62e2dc8e02aa1c0b0aba"
PREPARE = HERE / "paper58_wal_prepare_v2.py"
PREPARE_SHA = "e9f9e17cb48e6070c015fe0155c28a8004b9e5afbc4db6f8809fe8bc8a671b52"
CLEAN_POSTMASTER = HERE / "paper58_clean_postmaster_v1.py"
CLEAN_POSTMASTER_SHA = (
    "5999ccb210e896403f8586d1b3006e45bd996ec5bf268655d7398968d3ec6cc0"
)
BASE_GUEST_SHA = "476ca3d6f4972da35181949821868bfdf76a9fee315f4b27d99683c11ce25c03"
CUSTODY_SHA = "51453d2edcaf7734d9569b2d0504960b239f8f0ceddf3861ce24a8a182e15af1"
LOADER_SOURCE_SHA = "c03cd247f8994770b557b864e10a913ed3969139b6fca65b0331d980a0c9aee9"
LOADER_SHA = "3df3b776bc52e95d23931019d59bc2086276e3ca4046734e3af61adcd60af95d"
PROCESS_SHA = "661c67b5438aa19cc6cecbdff3057cc60b38190b3ca3ef4f8b5cb2216b170ea4"
STARTUP_LIMIT = 2 * 1024 * 1024
SUCCESS = {"status": "PAPER_WAL_RECOVERED", "execution_authority": False}


class PaperResidueRecoveryRefused(ValueError):
    """The local residue recovery setup did not match the reviewed contract."""


def need(condition):
    if not condition:
        raise PaperResidueRecoveryRefused("paper_residue_recovery_refused") from None


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def load_controller(path):
    """Load the approved stock controller from an explicitly supplied location."""
    need(path.is_absolute() and path.name == CONTROLLER_NAME)
    need(path.resolve(strict=True) == path)
    before = path.lstat()
    need(
        stat.S_ISREG(before.st_mode)
        and not getattr(before, "st_file_attributes", 0)
        & stat.FILE_ATTRIBUTE_REPARSE_POINT
        and 0 < before.st_size <= CONTROLLER_LIMIT
    )

    def key(info):
        return info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns

    with path.open("rb") as stream:
        need(key(os.fstat(stream.fileno())) == key(before))
        raw = stream.read(CONTROLLER_LIMIT + 1)
        need(key(os.fstat(stream.fileno())) == key(before))
    need(key(path.lstat()) == key(before))
    need(len(raw) == before.st_size and sha(raw) == CONTROLLER_SHA)
    module = ModuleType("_paper58_residue_stock_recovery")
    module.__file__ = str(path)
    need(module.__name__ not in sys.modules)
    sys.modules[module.__name__] = module
    exec(compile(raw, str(path), "exec"), vars(module))  # noqa: S102 - Exact approved bytes.
    return module


def verify_encoded(encoded, expected, limit):
    need(type(encoded) is bytes and 0 < len(encoded) <= 4 * ((limit + 2) // 3))
    raw = base64.b64decode(encoded, validate=True)
    need(
        0 < len(raw) <= limit
        and base64.b64encode(raw) == encoded
        and sha(raw) == expected
    )


def reframe_startup(
    package,
    stock,
    *,
    guest_pin,
    base_guest_pin,
    base_pins,
    extension_pins,
    guest,
    prepare,
    clean_postmaster,
):
    """Recheck the stock four frames and change only the two guest components."""
    startup, base_pin, extras_pin = stock
    need(type(startup) is bytes and 0 < len(startup) <= STARTUP_LIMIT)
    need(startup.endswith(b"\n") and startup.count(b"\n") == 4)
    program, base_guest, extras_line, base_line, empty = startup.split(b"\n")
    need(not empty and all((program, base_guest, extras_line, base_line)))
    verify_encoded(program, guest_pin, 65536)
    verify_encoded(base_guest, base_guest_pin, 65536)
    need(sha(extras_line + b"\n") == extras_pin and sha(base_line + b"\n") == base_pin)
    extras = json.loads(extras_line)
    base = json.loads(base_line)
    need(type(extras) is dict and extras.keys() == extension_pins.keys())
    need(type(base) is dict and base.keys() == base_pins.keys())
    need(
        package.canonical(extras) == extras_line
        and package.canonical(base) == base_line
    )
    for name, expected in extension_pins.items():
        value = extras[name]
        need(type(value) is str and value.isascii())
        verify_encoded(value.encode("ascii"), expected, 65536)
    for name, expected in base_pins.items():
        record = base[name]
        need(type(record) is dict and record.keys() == {"b64", "sha256"})
        need(
            record["sha256"] == expected
            and type(record["b64"]) is str
            and record["b64"].isascii()
        )
        limit = (
            2 * 1024 * 1024
            if name == "inventory"
            else (137370 if name == "custody" else 65536)
        )
        verify_encoded(record["b64"].encode("ascii"), expected, limit)

    need("prepare" in extras and "clean_postmaster" not in extras)
    for source in (guest, prepare, clean_postmaster):
        need(type(source) is bytes and 0 < len(source) <= 65536)
    extras["prepare"] = base64.b64encode(prepare).decode("ascii")
    extras["clean_postmaster"] = base64.b64encode(clean_postmaster).decode("ascii")
    updated = package.canonical(extras) + b"\n"
    assembled = (
        base64.b64encode(guest)
        + b"\n"
        + base_guest
        + b"\n"
        + updated
        + base_line
        + b"\n"
    )
    need(len(assembled) <= STARTUP_LIMIT)
    return assembled, base_pin, sha(updated)


class ResidueTransport:
    """Supply only the upgraded recover guest to a stock RecoverySession."""

    def __init__(self, stock):
        self.stock = stock

    def startup_inputs(self, package, legacy):
        stock = self.stock
        guest = stock.measured(package, GUEST, GUEST_SHA)
        prepare = stock.measured(package, PREPARE, PREPARE_SHA)
        helper = stock.measured(package, CLEAN_POSTMASTER, CLEAN_POSTMASTER_SHA)
        return reframe_startup(
            package,
            stock.startup_inputs(package, legacy),
            guest_pin=stock.GUEST_PIN,
            base_guest_pin=BASE_GUEST_SHA,
            base_pins={name: pin for name, (_, pin) in stock.BASE_MODULES.items()}
            | {"custody": CUSTODY_SHA},
            extension_pins={name: pin for name, (_, pin) in stock.EXTENSIONS.items()},
            guest=guest,
            prepare=prepare,
            clean_postmaster=helper,
        )

    @contextmanager
    def open_guest(self, package, legacy, original, *, mode, wire, preflight):
        need(mode == "recover")
        preflight()
        stock = self.stock
        prior = stock.measured_module(
            package,
            "_paper58_residue_recovery_loader",
            stock.BASE / "verify_paper_wal_windows_wsl.py",
            LOADER_SOURCE_SHA,
        )
        process = stock.measured_module(
            package,
            "_paper58_residue_recovery_process",
            stock.BASE / "paper_wal_bridge_process.py",
            PROCESS_SHA,
        )
        guard = "len(sys.argv) != 3:"
        need(prior.LOADER.count(guard) == 1)
        loader = prior.LOADER.replace(guard, "len(sys.argv) != 5:")
        need(sha(loader.encode("utf-8")) == LOADER_SHA)
        startup, base_pin, extras_pin = self.startup_inputs(package, legacy)
        environment = original["_environment"]()
        executable = Path(environment["SYSTEMROOT"]) / "System32/wsl.exe"
        command = [
            str(executable),
            "--distribution",
            "CTCC-Validation-20260919",
            "--user",
            "root",
            "--exec",
            "/usr/bin/env",
            "-i",
            "PATH=/usr/sbin:/usr/bin:/sbin:/bin",
            "LANG=C",
            "LC_ALL=C",
            "/usr/bin/python3",
            "-I",
            "-S",
            "-B",
            "-c",
            loader,
            GUEST_SHA,
            base_pin,
            mode,
            extras_pin,
        ]
        with tempfile.TemporaryFile(mode="w+b") as log:
            try:
                with process.open_child_bridge(
                    command,
                    environment=environment,
                    startup=startup,
                    max_frame=wire.MAX_FRAME,
                    timeout=150,
                    stderr=log,
                ) as channel:
                    raw = channel.receive()
                    first = json.loads(raw)
                    need(
                        type(first) is dict
                        and first.keys() == {"status", "mode", "execution_authority"}
                        and first["status"] == "PAPER_WAL_GUEST_READY"
                        and first["mode"] == mode
                        and first["execution_authority"] is False
                        and raw == package.canonical(first) + b"\n"
                    )
                    yield channel, lambda: stock._diagnostic(log)[0]
            except (ValueError, OSError):
                _, phase, site = stock._diagnostic(log)
                if phase is not None:
                    raise stock.PaperWalGuestRefused(phase, site) from None
                raise


def recover(controller, descriptor):
    need(type(descriptor) is str and PureWindowsPath(descriptor).is_absolute())
    components = controller.components()
    parts = {**components, "transport": ResidueTransport(components["transport"])}
    session = controller.RecoverySession(parts, descriptor)
    _, history = session.snapshot()
    need(session.route("Recover-WAL", history) == "recover-wal")
    result = session.recover()
    need(
        type(result) is dict
        and result == SUCCESS
        and result["execution_authority"] is False
    )
    return result


class Parser(argparse.ArgumentParser):
    def error(self, _message):
        raise PaperResidueRecoveryRefused("paper_residue_arguments_refused") from None


def main():
    need(os.name == "nt" and sys.flags.isolated == sys.flags.dont_write_bytecode == 1)
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("mode", choices=("Recover-WAL",))
    parser.add_argument("--descriptor", required=True)
    parser.add_argument("--recovery-controller", required=True, type=Path)
    args = parser.parse_args()
    need(PureWindowsPath(args.descriptor).is_absolute())
    print(
        json.dumps(
            recover(load_controller(args.recovery_controller), args.descriptor),
            sort_keys=True,
            separators=(",", ":"),
        ),
        flush=True,
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (Exception, KeyboardInterrupt):  # noqa: BLE001 - Publish only the fixed refusal.
        print(
            '{"execution_authority":false,"status":"PAPER_RESIDUE_RECOVERY_REFUSED"}',
            flush=True,
        )
        raise SystemExit(2) from None
