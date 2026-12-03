"""Offline negative admission for the stopped owner path; no PostgreSQL IO."""

from dataclasses import asdict, replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import native_owner_upgrade_0063_v1 as subject
from tests.unit.test_native_owner_upgrade_0057_v1 import _pins as previous_pins


def pins(head="0061", installed=None):
    old = previous_pins()
    return subject.OwnerProfileUpgrade0063PinsV1(
        old.source_commit,
        old.source_tree,
        old.source_archive_sha256,
        replace(old.route, database_head=head),
        old.role_names,
        old.role_oids,
        installed,
    )


def state(head="0061"):
    return {
        "head": head,
        "relations": (("alembic_version", 1, "r"), ("retained_report", 2, "r")),
        "snapshot": {
            "row_encoding": subject.retained.ROW_ENCODING,
            "rows": [["retained_report", 1, "a" * 64]],
            "row_layouts": [["retained_report", 2]],
            "sequence_state": [],
            "role_state_sha256": "b" * 64,
            "schema_sha256": "c" * 64,
        },
        "logical": {"definitions_sha256": "d" * 64, "acl_sha256": "e" * 64},
        "acl_catalog_sha256": "f" * 64,
        "cold_catalog_sha256": "1" * 64,
        "legacy_catalog_sha256": "2" * 64 if head == "0063" else None,
        "retained_prepared_count": 0,
        "retained_prepared_sha256": "3" * 64,
        "retained_uncertain_count": 0,
    }


def test_only_physical_0061_can_advance_and_0063_is_readback_only():
    subject._pins(pins())
    subject._pins(pins("0063", "a" * 64))
    assert (
        len(subject.profiles.grant_plan(subject.profiles.DB0063, pins().role_names))
        == 47
    )
    for invalid in (
        pins("0062"),
        pins("0060"),
        pins("0061", "a" * 64),
        replace(pins(), role_oids=(pins().route.owner_oid, 8, 9)),
    ):
        with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
            subject._pins(invalid)


@pytest.mark.parametrize(
    "head,confirmation",
    [
        ("0061", "wrong"),
        ("0062", None),
        ("0063", subject.CONFIRMATION),
    ],
)
async def test_wrong_head_or_confirmation_refuses_before_archive_or_database(
    monkeypatch, head, confirmation
):
    monkeypatch.setattr(
        subject,
        "_prepare",
        lambda *_args: pytest.fail("preflight must not run"),
    )
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        await subject.install_reviewed_owner_profile_0063_v1(
            pins(head),
            owner_dsn_file=None,
            ca_file=None,
            source_archive_file=None,
            confirmation=confirmation,
        )


def test_retained_rows_cold_guard_and_uncertain_state_must_survive():
    before = state()
    after = state("0063")
    after["snapshot"]["schema_sha256"] = "9" * 64
    subject._preserved(before, after)
    for key, replacement in (
        ("rows", [["retained_report", 1, "8" * 64]]),
        ("role_state_sha256", "8" * 64),
    ):
        altered = state("0063")
        altered["snapshot"][key] = replacement
        with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
            subject._preserved(before, altered)
    altered = state("0063")
    altered["cold_catalog_sha256"] = "8" * 64
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        subject._preserved(before, altered)
    altered = state("0063")
    altered["retained_uncertain_count"] = 1
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        subject._preserved(before, altered)


@pytest.mark.parametrize("prepared,uncertain", [(1, 0), (0, 1)])
async def test_prepared_or_uncertain_state_refuses_before_any_migration(
    monkeypatch, prepared, uncertain
):
    async def nothing(*_args, **_kwargs):
        return None

    async def catalog(*_args):
        return "a" * 64

    async def held(*_args):
        return prepared, "b" * 64, uncertain

    monkeypatch.setattr(
        subject.retained.heap_am, "require_native_owner_storage_v1", nothing
    )
    monkeypatch.setattr(subject.flat_tools, "_checked_connection", nothing)
    monkeypatch.setattr(subject.report_tools, "_catalog_state", catalog)
    monkeypatch.setattr(
        subject.cold_catalog, "observe_catalog", lambda *_args, **_kwargs: {}
    )
    monkeypatch.setattr(subject.cold_tools, "_stopped_and_retained", held)
    connection = SimpleNamespace(scalar=lambda *_args: None)
    graph = SimpleNamespace(
        get_revision=lambda *_args: SimpleNamespace(module=object())
    )

    async def scalar(_sql):
        return {"functions": {"functions": []}}

    connection.scalar = scalar
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        await subject._inventory(connection, pins(), "0061", graph, read_only=True)


async def test_exact_graph_does_not_skip_0062_and_refuses_changed_rows(monkeypatch):
    transitions = []
    altered = False

    async def inventory(_connection, _pins, head, _graph, *, read_only):
        assert read_only is False
        result = state(head)
        if altered and head == "0062":
            result["snapshot"]["rows"] = [["retained_report", 1, "f" * 64]]
        return result

    class Connection:
        async def run_sync(self, callback, _graph, previous, target):
            assert callback is subject.cold_tools._migrate_to
            transitions.append((previous, target))

    monkeypatch.setattr(subject, "_inventory", inventory)
    assert (await subject._apply(Connection(), pins(), object()))["head"] == "0063"
    assert transitions == [("0061", "0062"), ("0062", "0063")]
    altered, transitions = True, []
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        await subject._apply(Connection(), pins(), object())
    assert transitions == [("0061", "0062")]


def test_private_reviewed_pins_reject_hash_and_field_tampering(monkeypatch):
    expected = pins("0063", "a" * 64)
    body = {"schema": subject.PINS_SCHEMA, **asdict(expected)}
    monkeypatch.setattr(
        subject.private_inputs, "_require_private_file", lambda _path: None
    )
    path = Path("declared-fixture-only.json")
    raw = subject.canonical(body)
    monkeypatch.setattr(
        subject, "_read_bounded_regular_file_v1", lambda _path, _limit: raw
    )
    assert subject._load_pins(path, subject.sha(raw)) == expected
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        subject._load_pins(path, "0" * 64)
    changed = subject.canonical({**body, "extra_authority": True})
    monkeypatch.setattr(
        subject, "_read_bounded_regular_file_v1", lambda _path, _limit: changed
    )
    with pytest.raises(subject.OwnerProfileUpgrade0063Refused):
        subject._load_pins(path, subject.sha(changed))


def test_readback_receipt_never_claims_install_or_execution():
    observed = state("0063")
    identity = SimpleNamespace(stable_identity_sha256="9" * 64)
    receipt = subject._receipt(
        pins("0063", "1" * 64),
        identity,
        identity,
        observed,
        observed,
        status="ALREADY_INSTALLED_READBACK_PASS",
    )
    assert receipt["database_head_after"] == "0063"
    assert receipt["restricted_grant_statements_after"] == 47
    assert receipt["commit_provenance_verified"] is False
    assert receipt["execution_authority"] is receipt["startup_admission"] is False
    assert receipt["order_writes"] == receipt["venue_requests"] == 0
