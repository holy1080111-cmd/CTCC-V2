"""Pure admission and receipt checks for the owner route; no database access."""

from copy import deepcopy
from dataclasses import asdict, replace
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import native_owner_upgrade_0059_v1 as subject
from scripts import native_owner_upgrade_0060_v1 as report_owner
from tests.unit.test_native_owner_upgrade_0057_v1 import _document, _pins


def pins(head="0058", installed=None):
    old = _pins()
    return subject.OwnerProfileUpgrade0059PinsV1(
        old.source_commit,
        old.source_tree,
        old.source_archive_sha256,
        replace(old.route, database_head=head),
        old.role_names,
        old.role_oids,
        installed,
    )


def test_exact_writer_and_only_one_nongrantable_execute_statement():
    current = pins()
    subject._pins(current)
    grant = subject._grant_delta(current.role_names)
    assert grant.sql() == (
        "GRANT EXECUTE ON FUNCTION public."
        "qualification_native_retrospective_oco_flat_data_v59(text, timestamp with time zone) "
        'TO "ctcc_writer"'
    )
    with pytest.raises(ValueError):
        subject._pins(replace(current, role_names=("public", *current.role_names[1:])))
    with pytest.raises(subject.OwnerProfileUpgrade0059Refused):
        subject._pins(
            replace(
                current, role_oids=(current.route.owner_oid, *current.role_oids[1:])
            )
        )


@pytest.mark.parametrize(
    "head,phrase", [("0058", "wrong"), ("0059", subject.CONFIRMATION), ("0057", None)]
)
async def test_unsupported_write_is_refused_before_opening_any_database(
    monkeypatch, head, phrase
):
    def access_forbidden(*_args):
        pytest.fail("unexpected preparation")

    monkeypatch.setattr(subject, "_prepare", access_forbidden)
    with pytest.raises(subject.OwnerProfileUpgrade0059Refused):
        await subject.install_reviewed_owner_profile_0059_v1(
            pins(head),
            owner_dsn_file=None,
            ca_file=None,
            source_archive_file=None,
            confirmation=phrase,
        )


def test_private_pins_require_exact_canonical_bytes_and_hash(monkeypatch):
    expected = pins("0059", "1" * 64)
    body = {"schema": subject.PINS_SCHEMA, **asdict(expected)}
    for item in (body, {**body, "unused_dsn": "sensitive-canary"}):
        raw = subject.canonical(item)
        monkeypatch.setattr(
            subject.private_inputs, "_require_private_file", lambda _path: None
        )
        monkeypatch.setattr(
            subject, "_read_bounded_regular_file_v1", lambda _path, _limit, raw=raw: raw
        )
        path = Path("fixture-only.private.json")
        if item is body:
            assert subject._load_pins(path, subject.sha(raw)) == expected
            with pytest.raises(subject.OwnerProfileUpgrade0059Refused):
                subject._load_pins(path, "0" * 64)
        else:
            with pytest.raises(subject.OwnerProfileUpgrade0059Refused):
                subject._load_pins(path, subject.sha(raw))


class StoppedConnection:
    def __init__(self, *, blockers=0, retained=1, active=False, ordinary_order=0):
        self.document = _document()
        self.recovery_counts = (blockers, retained)
        self.document["automation"][0]["armed"] = active
        self.document["counts"]["mirror_orders"] = ordinary_order

    async def scalar(self, sql):
        if "pg_catalog.clock_timestamp()" in sql.text:
            return datetime.fromisoformat(self.document["now"])
        if "FROM public.demo_automation_state" in sql.text:
            return self.document["automation"]
        matched = next(
            name
            for name, query in subject.owner_tools._COUNTS.items()
            if sql.text == query
        )
        assert matched != "reservations"
        return self.document["counts"][matched]

    async def execute(self, sql):
        if sql is subject._RECOVERY_INVENTORY:
            return SimpleNamespace(one=lambda: self.recovery_counts)
        assert sql is subject._STOPPED_CONTROLS
        rows = deepcopy(self.document["controls"])
        for row in rows:
            for key in ("lease_until", "created_at", "updated_at"):
                row[key] = datetime.fromisoformat(row[key])
        return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: rows))


@pytest.mark.parametrize(
    "changes", [{"blockers": 1}, {"active": True}, {"ordinary_order": 1}]
)
async def test_other_pending_or_active_state_cannot_use_recovery_exception(changes):
    with pytest.raises(ValueError):
        await subject._stopped_inventory(StoppedConnection(**changes))


async def test_stopped_inventory_retains_reported_eligible_history_count():
    assert await subject._stopped_inventory(StoppedConnection(retained=2)) == 2


def inventory():
    return {
        "relations": (("retained_history", 100, "r"),),
        "unchanged_catalog_sha256": "1" * 64,
        "snapshot": {
            "row_encoding": subject.retained_rows.ROW_ENCODING,
            "rows": [["retained_history", 1, "2" * 64]],
            "row_layouts": [["retained_history", 100]],
            "sequence_state": [],
            "role_state_sha256": "3" * 64,
            "schema_sha256": "4" * 64,
        },
        "logical": {"definitions_sha256": "5" * 64, "acl_sha256": "6" * 64},
        "retained_marked_demo_uncertain_count": 1,
    }


def test_only_reviewed_schema_delta_and_unchanged_held_rows_are_eligible():
    before, after = inventory(), inventory()
    after["snapshot"]["schema_sha256"] = "7" * 64
    after["logical"]["definitions_sha256"] = "8" * 64
    subject._preserved(before, after)
    assert subject._installed_pin(before) != subject._installed_pin(after)
    after["snapshot"]["rows"][0][2] = "9" * 64
    with pytest.raises(subject.OwnerProfileUpgrade0059Refused):
        subject._preserved(before, after)
    after = inventory()
    after["retained_marked_demo_uncertain_count"] = 0
    with pytest.raises(subject.OwnerProfileUpgrade0059Refused):
        subject._preserved(before, after)


def test_installed_observation_does_not_claim_commit_or_execution():
    state = inventory()
    receipt = subject._receipt(
        pins("0059"),
        SimpleNamespace(manifest_sha256="f" * 64, migration_sha256="d" * 64),
        SimpleNamespace(stable_identity_sha256="c" * 64),
        SimpleNamespace(stable_identity_sha256="b" * 64),
        state,
        state,
        status="INSTALLED_OBSERVED_READBACK_PASS",
    )
    assert receipt["status"] == "INSTALLED_OBSERVED_READBACK_PASS"
    assert receipt["grants_executed"] == 0
    assert receipt["retained_marked_demo_uncertain_count"] == 1
    assert (
        receipt["commit_provenance_verified"] is receipt["execution_authority"] is False
    )


def test_reporting_profile_adds_only_the_retrospective_predicate_to_writer():
    current = pins()
    statement = report_owner._grant_delta(current.role_names)
    assert statement.sql() == (
        "GRANT EXECUTE ON FUNCTION public."
        "qualification_native_retrospective_report_eligible_v60(text, text, text, text) "
        'TO "ctcc_writer"'
    )


@pytest.mark.parametrize(
    "head,phrase",
    [("0059", "wrong"), ("0060", report_owner.CONFIRMATION), ("0058", None)],
)
async def test_reporting_profile_refuses_an_ineligible_upgrade_before_preflight(
    monkeypatch, head, phrase
):
    current = pins(head)
    reviewed = report_owner.OwnerProfileUpgrade0060PinsV1(
        current.source_commit,
        current.source_tree,
        current.source_archive_sha256,
        current.route,
        current.role_names,
        current.role_oids,
    )
    called = []
    monkeypatch.setattr(report_owner, "_prepare", lambda *args: called.append(args))
    with pytest.raises(report_owner.OwnerProfileUpgrade0060Refused) as refused:
        await report_owner.install_reviewed_owner_profile_0060_v1(
            reviewed,
            owner_dsn_file=None,
            ca_file=None,
            source_archive_file=None,
            confirmation=phrase,
        )
    assert refused.value.stage == "INPUTS"
    assert not called
