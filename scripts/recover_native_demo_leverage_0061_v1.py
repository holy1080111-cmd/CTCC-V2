"""Resolve an expired, unattempted Demo leverage intent in stopped DB0061."""

from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict

from app.config.settings import get_settings
from app.database.repositories import native_leverage_configuration_cold_0061_v1 as cold
from app.demo_automation import native_caller_v2 as caller
from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_qualification.reservations import LedgerScope


async def recover_configured_demo_leverage_0061_v1(intent_id, *, resolve):
    """Get a fresh signed account identity before the sole local result transaction."""
    if not (
        type(intent_id) is str
        and len(intent_id) == 64
        and all(digit in "0123456789abcdef" for digit in intent_id)
        and type(resolve) is bool
    ):
        raise cold.NativeLeverageColdConfigurationRefused(
            "native_configuration_cold_recovery_refused"
        )
    settings = get_settings()
    selectors._require_recovery_only_policy_0059(settings)
    client = OkxDemoPrivateRestClient(settings=settings)
    selection = factories = result = None
    readback_required = False
    try:
        with client.pinned_read_session() as lease:
            selection = await selectors.select_demo_configuration_recovery_0061_v1(
                private_client=client,
                read_session=lease,
                instrument_ids=(settings.okx_demo_allowed_symbol_list[0],),
            )
            factories = selection.factories
            entry = selectors._record(selection)
            roles = entry["source_roles_0056"]
            if (
                entry["purpose_0056"] is not selectors._CONFIGURATION_RECOVERY_0061
                or selectors._selection_database_profile_0056(selection)
                is not profiles.DB0061
            ):
                raise cold.NativeLeverageColdConfigurationRefused(
                    "native_configuration_cold_recovery_refused"
                )
            scope = LedgerScope(
                environment="demo",
                account_id=selection.scope_config.expected_uid,
                settlement_currency="USDT",
            )
            operation = (
                cold.reconcile_expired_prepared_leverage_configuration_0061_v1
                if resolve
                else cold.observe_expired_prepared_leverage_configuration_0061_v1
            )
            result = await operation(factories, roles, scope, intent_id)
        return result
    except cold.NativeLeverageColdConfigurationUncertain:
        readback_required = True
        raise
    except BaseException:
        if resolve and result is not None:
            raise cold.NativeLeverageColdConfigurationUncertain(
                "native_configuration_cold_recovery_readback_required"
            ) from None
        raise
    finally:
        if selection is not None:
            try:
                await caller._dispose_selection(selection, factories)
            except BaseException:
                if resolve and (result is not None or readback_required):
                    raise cold.NativeLeverageColdConfigurationUncertain(
                        "native_configuration_cold_recovery_readback_required"
                    ) from None
                raise


def main(argv=None):
    class PrivateParser(argparse.ArgumentParser):
        def error(self, message):
            raise cold.NativeLeverageColdConfigurationRefused(
                "native_configuration_cold_recovery_refused"
            )

    parser = PrivateParser(allow_abbrev=False)
    parser.add_argument("--intent-id", required=True)
    parser.add_argument(
        "--resolve", action="store_true", help="Append one verified no-attempt result."
    )
    try:
        args = parser.parse_args(argv)
        proof = asyncio.run(
            recover_configured_demo_leverage_0061_v1(
                args.intent_id, resolve=args.resolve
            )
        )
        document = asdict(proof)
        document["result_recorded_at"] = proof.result_recorded_at.isoformat()
        document["observed_at"] = proof.observed_at.isoformat()
        result = canonical(document).decode("ascii")
    except cold.NativeLeverageColdConfigurationUncertain:
        print('{"status":"INCOMPLETE","code":"cold_configuration_readback_required"}')
        return 3
    except Exception:  # noqa: BLE001 -- do not report role names, credentials or raw pages.
        print('{"status":"REFUSED","code":"cold_configuration_recovery_refused"}')
        return 1
    print(result)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
