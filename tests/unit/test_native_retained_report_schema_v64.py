"""Offline definition checks; actual catalog acceptance requires PostgreSQL readback."""

from copy import deepcopy

import pytest

from app.domain import native_retained_report_schema_v64 as current
from app.domain import native_retrospective_report_schema_v60 as old_report
from app.domain import native_stopped_legacy_exposure_0063_v1 as old_legacy


def _catalog():
    owner, writer = 101, 102
    acl = [[owner, owner, "EXECUTE", False], [writer, owner, "EXECUTE", False]]
    return [
        {
            "oid": 201,
            "name": current.REPORT_FUNCTION,
            "namespace": "public",
            "owner": owner,
            "arguments": "text, text, text, text",
            "returns": "boolean",
            "language": "plpgsql",
            "security_definer": False,
            "kind": "f",
            "volatility": "v",
            "parallel": "u",
            "strict": False,
            "leakproof": False,
            "returns_set": False,
            "defaults": 0,
            "support_zero": True,
            "config": ["search_path=pg_catalog, pg_temp"],
            "source": current.REPORT_BODY,
            "acl_valid": True,
            "acl": acl,
        },
        {
            "oid": 202,
            "name": current.LEGACY_FUNCTION,
            "namespace": "public",
            "owner": owner,
            "arguments": "",
            "returns": "jsonb",
            "language": "sql",
            "security_definer": True,
            "kind": "f",
            "volatility": "s",
            "parallel": "u",
            "strict": False,
            "leakproof": False,
            "returns_set": False,
            "defaults": 0,
            "support_zero": True,
            "config": ["search_path=pg_catalog, pg_temp", "row_security=off"],
            "source": current.LEGACY_BODY,
            "acl_valid": True,
            "acl": acl,
        },
    ]


def test_db64_definitions_are_only_versioned_successors():
    report = current.REPORT_SQL
    report = report.replace(current.REPORT_FUNCTION, old_report.FUNCTION)
    report = report.replace("ARRAY['0064']", "ARRAY['0060']")
    assert report == old_report.PREDICATE_SQL
    legacy = current.LEGACY_SQL.replace(current.LEGACY_FUNCTION, old_legacy.FUNCTION)
    legacy = legacy.replace("ARRAY['0064']", "ARRAY['0063']")
    assert legacy == old_legacy.CREATE_SQL
    assert current.REPORT_SQL.count("ARRAY['0064']") == 1
    assert current.LEGACY_SQL.count("ARRAY['0064']") == 1
    assert old_report.FUNCTION not in current.REPORT_SQL
    assert old_legacy.FUNCTION not in current.LEGACY_SQL


def test_db64_catalog_requires_two_exact_private_functions():
    original = _catalog()
    assert current.observe_catalog(original, owner=101, writer=102) == (
        (current.LEGACY_FUNCTION, 202),
        (current.REPORT_FUNCTION, 201),
    )
    for name, value in (
        ("source", "changed"),
        ("acl", [[0, 101, "EXECUTE", False], *original[0]["acl"]]),
        ("security_definer", True),
        ("config", None),
        ("namespace", "other"),
    ):
        changed = deepcopy(original)
        changed[0][name] = value
        with pytest.raises(ValueError, match="retained_report64_catalog_refused"):
            current.observe_catalog(changed, owner=101, writer=102)
    with pytest.raises(ValueError, match="retained_report64_catalog_refused"):
        current.observe_catalog(original[:1], owner=101, writer=102)
