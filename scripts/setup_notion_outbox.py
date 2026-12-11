"""Set up the Notion binding or inspect delivery state.

The delivery check only reads Notion, with an optional verified local journal append.
Creates no Notion pages/database/properties and never enables a worker or trades.
Token files are written outside Git/evidence roots with user-only permissions.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import hashlib
import hmac
import json
import os
import uuid
import warnings
from datetime import UTC, datetime
from pathlib import Path

from pydantic import SecretStr

from app.trade_evidence import notion_adapter as notion
from app.trade_evidence import outbox, reporting_control, storage
from app.trade_evidence.native_outbox_root_pin_v1 import pin_outbox_root_v1
from app.trade_evidence.notion_binding import (
    database_sources,
    external_secret_path,
    load_destination,
    load_private_token,
    private_file,
    read_notion_report_list,
    read_notion_resource,
    save_private_token,
    verify_binding,
)
from app.trade_evidence.runtime import inspect_local_queue, isolated_client


def choose(entries, *, prompt, input_fn=input):
    if not entries:
        raise ValueError("notion_setup_required_field_missing")
    for index, item in enumerate(entries, 1):
        # JSON escaping prevents remote field names from injecting terminal controls.
        print(f"{index}: {json.dumps(item, ensure_ascii=True)}")
    selected = input_fn(prompt)
    if (
        not selected.isascii()
        or not selected.isdigit()
        or not 1 <= int(selected) <= len(entries)
    ):
        raise ValueError("notion_setup_selection_invalid")
    return entries[int(selected) - 1]


async def discover_destination(
    client, token, database_id, *, input_fn=input, source_id=None, property_names=None
):
    database_id = notion._uuid(database_id)
    database = await read_notion_resource(
        client, token, kind="databases", identity=database_id
    )
    source_ids = database_sources(database, database_id)
    selected = (
        notion._uuid(source_id)
        if source_id is not None
        else choose(list(source_ids), prompt="Data source number: ", input_fn=input_fn)
    )
    if selected not in source_ids:
        raise ValueError("notion_setup_source_not_in_database")
    if property_names is not None and set(property_names) != set(notion.ROLES):
        raise ValueError("notion_setup_exact_property_names_required")
    schema = await read_notion_resource(
        client, token, kind="data_sources", identity=selected
    )
    properties = schema.get("properties")
    if type(properties) is not dict or len(properties) > 256:
        raise ValueError("notion_setup_schema_invalid")
    pins = []
    for role in notion.ROLES:
        kind = "title" if role == "report_id" else "rich_text"
        entries = [
            {"name": name, "property_id": item.get("id"), "kind": kind}
            for name, item in properties.items()
            if type(item) is dict and item.get("type") == kind
        ]
        if property_names is None:
            item = choose(
                entries, prompt=f"Property number for {role}: ", input_fn=input_fn
            )
        else:
            matches = [item for item in entries if item["name"] == property_names[role]]
            if len(matches) != 1:
                raise ValueError("notion_setup_property_name_or_type_mismatch")
            item = matches[0]
        pins.append(notion.NotionPropertyPin(role=role, **item))
    destination = notion.NotionDestination(
        database_id=database_id, data_source_id=selected, properties=tuple(pins)
    )
    notion._schema(schema, destination)
    receipt = await verify_binding(client, token, destination)
    return destination, receipt


def write_local_record(path: Path, raw: bytes):
    # The parent may have permissive inherited ACLs. Use the same owner-only,
    # CREATE_NEW and pinned-ancestor boundary as the token, for both destination
    # and setup receipt. Late failure retains every already-created file.
    with private_file(path, create=True) as fd:
        storage._write_fd(fd, raw)
        os.lseek(fd, 0, os.SEEK_SET)
        if storage._read_fd(fd, max(1, len(raw))) != raw:
            raise ValueError("notion_setup_local_readback_failed")


def _read_existing_destination(path: Path, expected_sha256: str):
    with private_file(path) as descriptor:
        raw = storage._read_fd(descriptor, 16384)
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise ValueError("notion_existing_destination_pin_mismatch")
    return load_destination(path, expected_sha256)


def _check_configuration(
    token_file, destination_file, destination_sha256, token, target
):
    after = _read_existing_destination(destination_file, destination_sha256)
    token_after = load_private_token(token_file)
    if after != target or not hmac.compare_digest(
        token.get_secret_value(), token_after.get_secret_value()
    ):
        raise ValueError("notion_existing_configuration_changed")


async def verify_existing(
    token_file: Path, destination_file: Path, destination_sha256: str
):
    """Verify the already configured private files and their exact remote schema."""
    if token_file == destination_file:
        raise ValueError("notion_existing_paths_must_differ")
    destination = _read_existing_destination(destination_file, destination_sha256)
    token = load_private_token(token_file)
    async with isolated_client() as client:
        proof = await verify_binding(client, token, destination)
    _check_configuration(
        token_file, destination_file, destination_sha256, token, destination
    )
    return {
        "schema": "ctcc.notion_existing_binding_readback.v1",
        "status": "EXISTING_BINDING_VERIFIED",
        "verified_at": datetime.now(UTC).isoformat(),
        "destination_file_sha256": destination_sha256,
        "readback": proof,
        "http_methods": ["GET"],
        "notion_writes": 0,
        "worker_started": False,
        "delivery_acceptance": False,
        "execution_authority": False,
    }


async def review_uncertain_delivery(
    token_file: Path,
    destination_file: Path,
    destination_sha256: str,
    *,
    outbox_root: Path,
    report_id: str,
    envelope_sha256: str,
    event_sha256: str,
    receipt_file: Path | None = None,
):
    """Inspect one sealed job, or append only an independently verified delivery."""
    if token_file == destination_file:
        raise ValueError("notion_existing_paths_must_differ")
    with (
        pin_outbox_root_v1(outbox_root) as pin,
        reporting_control.reporting_lease(pin.root, create=False) as control,
    ):
        before = outbox.read_job(pin.root, report_id)
        if (
            before.status != "uncertain"
            or before.envelope.envelope_sha256 != envelope_sha256
            or before.head.event_sha256 != event_sha256
        ):
            raise ValueError("notion_uncertain_identity_mismatch")
        if reporting_control.retry_delay(control, before.verified_at) != 0:
            raise ValueError("notion_uncertain_cooldown_pending")
        if receipt_file is not None:
            receipt_file = external_secret_path(receipt_file)
            if receipt_file.is_relative_to(pin.root) or receipt_file.exists():
                raise ValueError("notion_uncertain_receipt_path_refused")
        destination = _read_existing_destination(destination_file, destination_sha256)
        token = load_private_token(token_file)
        texts = notion._texts(before.envelope.payload, envelope_sha256)
        async with isolated_client() as client, asyncio.timeout(12) as deadline:
            proof = await verify_binding(client, token, destination)
            query = await read_notion_report_list(
                client, token, destination=destination, report_id=report_id
            )
        if deadline.expired():
            raise TimeoutError("notion_uncertain_readback_expired")
        found = notion._results(query)
        page_id = notion._page(found[0], destination, texts) if found else None
        _check_configuration(
            token_file, destination_file, destination_sha256, token, destination
        )
        pin.check()
        after = outbox.read_job(pin.root, report_id)
        if (
            after.envelope != before.envelope
            or after.events != before.events
            or after.verified_at < before.verified_at
        ):
            raise ValueError("notion_uncertain_job_changed")
        observation = {
            "schema": "ctcc.notion_uncertain_delivery_readback.v1",
            "status": "EXACT_ACTIVE_PAGE_FOUND" if page_id else "NO_ACTIVE_PAGE_FOUND",
            "envelope_sha256": envelope_sha256,
            "uncertain_event_sha256": event_sha256,
            "destination_file_sha256": destination_sha256,
            "readback": proof,
            "notion_query_response_sha256": notion._sha(notion._json(query)),
            "notion_page_id_sha256": notion._sha(page_id.encode("ascii"))
            if page_id
            else None,
            "started_at": before.verified_at.isoformat(),
            "completed_at": after.verified_at.isoformat(),
            "notion_writes": 0,
            "notion_worker_started": False,
            "retry_authorized": False,
            "execution_authority": False,
        }
        raw = notion._json(observation)
        receipt_sha256 = notion._sha(raw)
        local_status = "uncertain"
        if receipt_file is not None and page_id is not None:
            write_local_record(receipt_file, raw)
            with private_file(receipt_file) as descriptor:
                if storage._read_fd(descriptor, len(raw)) != raw:
                    raise ValueError("notion_uncertain_receipt_readback_failed")
            pin.check()
            result = outbox.reconcile_job(
                pin.root,
                outbox.Reconciliation(
                    report_id=report_id,
                    envelope_sha256=envelope_sha256,
                    uncertain_event_sha256=event_sha256,
                    resolution="delivered",
                    worker_quiesced=True,
                    receipt_sha256=receipt_sha256,
                    remote_page_id=page_id,
                ),
            )
            if result.status != "delivered":
                raise ValueError("notion_uncertain_reconciliation_unverified")
            local_status = result.status
        return {
            "observation": observation,
            "receipt_sha256": receipt_sha256,
            "outbox_status": local_status,
        }


async def configure(args):
    root = storage._root_path(args.outbox_root)
    if not root.is_dir():
        raise ValueError("notion_setup_outbox_root_missing")
    directory = args.private_directory
    external_secret_path(directory / "location-check.token")
    if directory.is_relative_to(root):
        raise ValueError("notion_secret_inside_outbox")
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    with warnings.catch_warnings():
        warnings.simplefilter("error", getpass.GetPassWarning)
        token = SecretStr(getpass.getpass("Notion runtime REST token (hidden): "))
    notion._secret(token)
    database_id = (
        args.database_id or input("Exact database ID (UUID, not URL): ").strip()
    )
    property_names = {
        role: getattr(args, role + "_property_name") for role in notion.ROLES
    }
    if all(value is None for value in property_names.values()):
        property_names = None
    elif any(value is None for value in property_names.values()):
        raise ValueError("notion_setup_exact_property_names_required")
    async with isolated_client() as client:
        destination, proof = await discover_destination(
            client,
            token,
            database_id,
            source_id=args.data_source_id,
            property_names=property_names,
        )
    identity = uuid.uuid4().hex
    token_file = directory / f"notion-{identity}.token"
    destination_file = directory / f"notion-{identity}.destination.json"
    receipt_file = directory / f"notion-{identity}.setup-receipt.json"
    save_private_token(token_file, token)
    raw = destination.model_dump_json().encode()
    write_local_record(destination_file, raw)
    digest = hashlib.sha256(raw).hexdigest()
    receipt = {
        "schema": "ctcc.notion_setup.v1",
        "verified_at": datetime.now(UTC).isoformat(),
        "destination_file_sha256": digest,
        "readback": proof,
        "http_methods": ["GET"],
        "notion_writes": 0,
        "worker_enabled": False,
        "execution_authority": False,
    }
    write_local_record(
        receipt_file, (json.dumps(receipt, sort_keys=True) + "\n").encode()
    )
    print("Verified real schema; worker remains disabled. Runtime configuration:")
    print("NOTION_OUTBOX_ENABLED=false")
    print(f"NOTION_OUTBOX_ROOT={root}")
    print(f"NOTION_OUTBOX_TOKEN_FILE={token_file}")
    print(f"NOTION_OUTBOX_DESTINATION_FILE={destination_file}")
    print(f"NOTION_OUTBOX_DESTINATION_SHA256={digest}")


class _PrivateArgumentParser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "NOTION_OUTBOX_ARGUMENTS_REFUSED\n")


def main(argv=None):
    parser = _PrivateArgumentParser(description=__doc__, allow_abbrev=False)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--verify-existing", action="store_true")
    action.add_argument(
        "--inspect-local", action="store_true", help="Count verified local queue states"
    )
    action.add_argument("--inspect-uncertain", metavar="REPORT_ID")
    action.add_argument("--reconcile-delivered", metavar="REPORT_ID")
    parser.add_argument("--token-file", type=Path)
    parser.add_argument("--destination-file", type=Path)
    parser.add_argument("--destination-sha256")
    parser.add_argument("--envelope-sha256")
    parser.add_argument("--uncertain-event-sha256")
    parser.add_argument("--receipt-file", type=Path)
    parser.add_argument("--outbox-root", type=Path)
    parser.add_argument("--database-id")
    parser.add_argument("--data-source-id")
    for role in notion.ROLES:
        parser.add_argument("--" + role.replace("_", "-") + "-property-name")
    default = (
        Path(os.environ.get("LOCALAPPDATA", Path.home() / ".local/share"))
        / "CTCC/private-notion"
    )
    parser.add_argument("--private-directory", type=Path)
    args = parser.parse_args(argv)
    setup_options = (
        args.private_directory,
        args.database_id,
        args.data_source_id,
        *(getattr(args, role + "_property_name") for role in notion.ROLES),
    )
    verify_arguments = (args.token_file, args.destination_file, args.destination_sha256)
    delivery_pins = (args.envelope_sha256, args.uncertain_event_sha256)
    if args.inspect_local:
        if args.outbox_root is None or any(
            value is not None
            for value in (
                *setup_options,
                *verify_arguments,
                *delivery_pins,
                args.receipt_file,
            )
        ):
            parser.error("local status requires only the private outbox root")
        try:
            counts = inspect_local_queue(args.outbox_root)
        except (Exception, KeyboardInterrupt):  # noqa: BLE001 -- Queue data stays private.
            print(
                json.dumps(
                    {
                        "status": "LOCAL_OUTBOX_STATUS_REFUSED",
                        "execution_authority": False,
                    },
                    sort_keys=True,
                )
            )
            raise SystemExit(1) from None
        print(
            json.dumps(
                {
                    "status": "LOCAL_OUTBOX_STATUS_VERIFIED",
                    "execution_authority": False,
                    "total": sum(counts.values()),
                    "counts": counts,
                },
                sort_keys=True,
            )
        )
        return
    review_id = args.inspect_uncertain or args.reconcile_delivered
    if review_id is not None:
        if (
            any(value is not None for value in setup_options)
            or not all((*verify_arguments, args.outbox_root, *delivery_pins))
            or (args.receipt_file is None) != (args.reconcile_delivered is None)
        ):
            parser.error(
                "uncertain review requires the private configuration and job pins"
            )
        try:
            result = asyncio.run(
                review_uncertain_delivery(
                    *verify_arguments,
                    outbox_root=args.outbox_root,
                    report_id=review_id,
                    envelope_sha256=args.envelope_sha256,
                    event_sha256=args.uncertain_event_sha256,
                    receipt_file=args.receipt_file,
                )
            )
        except (Exception, KeyboardInterrupt):  # noqa: BLE001 -- Private paths and provider data must stay local.
            print("NOTION_UNCERTAIN_DELIVERY_UNCONFIRMED")
            raise SystemExit(1) from None
        print(json.dumps(result, sort_keys=True))
        if args.reconcile_delivered and result["outbox_status"] != "delivered":
            raise SystemExit(1)
        return
    if any(value is not None for value in (*delivery_pins, args.receipt_file)):
        parser.error("delivery pins require an uncertain delivery operation")
    if args.verify_existing:
        if any(
            value is not None for value in (args.outbox_root, *setup_options)
        ) or not all(verify_arguments):
            parser.error("existing verification requires only the three private inputs")
        try:
            result = asyncio.run(verify_existing(*verify_arguments))
        except Exception:  # noqa: BLE001 -- Never render private paths or remote data.
            print("NOTION_EXISTING_BINDING_REFUSED")
            raise SystemExit(1) from None
        except KeyboardInterrupt:
            print("NOTION_EXISTING_BINDING_CANCELLED")
            raise SystemExit(1) from None
        print(json.dumps(result, sort_keys=True))
        return
    if args.outbox_root is None or any(value is not None for value in verify_arguments):
        parser.error("setup requires an outbox root and no existing binding inputs")
    args.private_directory = args.private_directory or default
    try:
        asyncio.run(configure(args))
    except (KeyboardInterrupt, EOFError):
        print("NOTION_SETUP_CANCELLED")
        raise SystemExit(1) from None
    except Exception:  # noqa: BLE001 -- Never print tokens, remote bodies, URLs or exception details.
        print("NOTION_SETUP_FAILED_CLOSED; no Notion pages created or worker enabled")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
