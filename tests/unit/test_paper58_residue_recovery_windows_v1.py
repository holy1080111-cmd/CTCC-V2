"""Offline checks for the Windows composition of the stock recovery session."""

import base64
import json
from types import SimpleNamespace

import pytest

from scripts import paper58_residue_recovery_windows_v1 as subject


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode("ascii")


@pytest.fixture
def inputs():
    package = SimpleNamespace(canonical=canonical)
    program = b"stock recovery guest"
    base_guest = b"stock base guest"
    base_raw = {"custody": b"stock custody", "helper": b"stock helper"}
    extension_raw = {"prepare": b"old preparation", "archive": b"stock archive"}

    def encoded(value):
        return base64.b64encode(value).decode("ascii")

    extras = canonical({key: encoded(raw) for key, raw in extension_raw.items()})
    base = canonical(
        {
            key: {"b64": encoded(raw), "sha256": subject.sha(raw)}
            for key, raw in base_raw.items()
        }
    )
    startup = b"\n".join(
        (base64.b64encode(program), base64.b64encode(base_guest), extras, base, b"")
    )
    pins = {
        "guest_pin": subject.sha(program),
        "base_guest_pin": subject.sha(base_guest),
        "base_pins": {key: subject.sha(raw) for key, raw in base_raw.items()},
        "extension_pins": {key: subject.sha(raw) for key, raw in extension_raw.items()},
        "guest": b"new guest",
        "prepare": b"new prepare",
        "clean_postmaster": b"new helper",
    }
    return (
        package,
        (startup, subject.sha(base + b"\n"), subject.sha(extras + b"\n")),
        pins,
    )


def test_preserves_both_stock_base_lines_and_unchanged_extensions(inputs):
    package, stock, pins = inputs
    new, base_pin, extensions_pin = subject.reframe_startup(package, stock, **pins)
    lines = new.splitlines()
    old = stock[0].splitlines()
    assert len(lines) == 4 and lines[1] == old[1] and lines[3] == old[3]
    assert base_pin == stock[1] and extensions_pin == subject.sha(lines[2] + b"\n")
    assert base64.b64decode(lines[0], validate=True) == pins["guest"]
    assert {
        key: base64.b64decode(value, validate=True)
        for key, value in json.loads(lines[2]).items()
    } == {
        "prepare": pins["prepare"],
        "clean_postmaster": pins["clean_postmaster"],
        "archive": b"stock archive",
    }


@pytest.mark.parametrize(
    "change", ("extra_line", "wrong_base_pin", "changed_member", "duplicate_key")
)
def test_refuses_invalid_original_frames_before_replacement(inputs, change):
    package, stock, pins = inputs
    startup, base_pin, extensions_pin = stock
    if change == "extra_line":
        startup += b"extra\n"
    elif change == "wrong_base_pin":
        base_pin = "0" * 64
    else:
        lines = startup.split(b"\n")
        if change == "changed_member":
            extras = json.loads(lines[2])
            extras["prepare"] = base64.b64encode(b"unexpected preparation").decode(
                "ascii"
            )
            lines[2] = canonical(extras)
        else:
            lines[2] = b'{"prepare":"QUFB","prepare":"QkJC","archive":"QUJD"}'
        startup = b"\n".join(lines)
        extensions_pin = subject.sha(lines[2] + b"\n")
    with pytest.raises(subject.PaperResidueRecoveryRefused):
        subject.reframe_startup(package, (startup, base_pin, extensions_pin), **pins)


@pytest.mark.parametrize("route", ("recover-wal", "reconcile-wal", "legacy-clean-stop"))
def test_only_the_existing_recover_route_delegates_with_private_parts(route):
    calls = []
    descriptor = "C:/fixture/descriptor.json"
    stock = object()
    sentinel = object()
    components = {"transport": stock, "host": sentinel}
    history = object()

    class Session:
        def __init__(self, parts, locator):
            assert locator == descriptor
            assert parts is not components and parts["host"] is sentinel
            assert isinstance(parts["transport"], subject.ResidueTransport)
            assert parts["transport"].stock is stock

        def snapshot(self):
            calls.append("snapshot")
            return {}, history

        def route(self, mode, observed):
            assert mode == "Recover-WAL" and observed is history
            calls.append("route")
            return route

        def recover(self):
            calls.append("recover")
            return {"status": "PAPER_WAL_RECOVERED", "execution_authority": False}

    controller = SimpleNamespace(components=lambda: components, RecoverySession=Session)
    if route == "recover-wal":
        assert subject.recover(controller, descriptor) == subject.SUCCESS
        assert calls == ["snapshot", "route", "recover"]
    else:
        with pytest.raises(subject.PaperResidueRecoveryRefused):
            subject.recover(controller, descriptor)
        assert calls == ["snapshot", "route"]
    assert components == {"transport": stock, "host": sentinel}


def test_refuses_unapproved_controller_bytes_before_import(tmp_path):
    controller = tmp_path / subject.CONTROLLER_NAME
    controller.write_bytes(b"raise AssertionError('unapproved import')\n")
    with pytest.raises(subject.PaperResidueRecoveryRefused):
        subject.load_controller(controller)
