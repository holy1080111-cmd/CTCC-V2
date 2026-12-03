"""Verify the exact DB0061 configuration guard and inherited physical layout."""

from hashlib import sha256

from app.domain import native_leverage_configuration_catalog_v55 as inherited
from app.domain import native_leverage_configuration_cold_schema_v61 as cold

_GUARD = "qualification_leverage_configuration_guard_v55"


def observe_catalog(value, *, owner, actor, owner_mode):
    if type(value) is not dict or type(value.get("functions")) is not dict:
        inherited._deny()
    functions = value["functions"]
    rows = functions.get("functions")
    if type(rows) is not list or any(type(row) is not dict for row in rows):
        inherited._deny()
    guards = [row for row in rows if row.get("name") == _GUARD]
    if len(guards) != 1:
        inherited._deny()
    guard = guards[0]
    [sql] = cold.upgrade_statements()
    body = sql.split("$f$")[1]
    definition = guard.get("definition")
    if (
        guard.get("source") != body
        or type(definition) is not str
        or definition.count(body) != 1
        or sha256(body.encode("ascii")).hexdigest() != cold.GUARD_BODY_SHA256_V61
    ):
        inherited._deny()

    # Only the guard body differs. It was just matched against the exact v61
    # body, including the body inside pg_get_functiondef. Use a private
    # structural input for the frozen validator's inherited metadata checks.
    [previous] = cold.downgrade_statements()
    structural_input = {
        **value,
        "functions": {
            **functions,
            "functions": [
                {**row, "source": previous.split("$f$")[1]} if row is guard else row
                for row in rows
            ],
        },
    }
    observed = inherited.observe_catalog(
        structural_input, owner=owner, actor=actor, owner_mode=owner_mode
    )
    # Publish only the actual v61 definition and its corresponding body digest.
    observed["definitions"]["functions"][_GUARD] = {
        "definition": definition,
        "body_sha256": cold.GUARD_BODY_SHA256_V61,
    }
    return observed
