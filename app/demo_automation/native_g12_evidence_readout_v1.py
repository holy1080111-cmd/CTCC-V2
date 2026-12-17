"""Cold, account-scoped inspection of the local Demo G12 evidence journal."""

import asyncio
import re
import sys
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import text

from app.api.security import require_ctcc_token
from app.core import native_locked_demo_control_0056_v1 as locked
from app.core import native_role_preflight_0056_full_diagnostic_v1 as roles56
from app.core import native_role_witness_0056_v1 as witness56
from app.core import native_writer_observation_0056_v1 as writer56
from app.core.native_startup_control_observation_0056_v1 import _factory_pins
from app.demo_automation import DemoAutomationBusyError, DemoAutomationSafetyError
from app.demo_automation import native_caller_v2 as caller
from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical, sha
from app.exchange.okx.private_rest import OkxDemoPrivateRestClient
from app.trade_qualification import g12_cold_readback_v1 as cold
from app.trade_qualification import native_continuation_guard_v1 as guard
from app.trade_qualification.models import require_aware

_ID = re.compile(r"[a-f0-9]{32}\Z", re.ASCII)
_READ_ONLY = text("SELECT pg_catalog.current_setting('transaction_read_only')")
_OBSERVATION = text("SELECT pg_catalog.clock_timestamp()")
_QUERY = text("""
SELECT c.invocation_id,c.environment,c.account_uid_sha256,c.event_key,
       c.claim_json,c.claim_sha256,c.db_claimed_at,
       p.claim_sha256 AS publication_claim_sha256,p.publication_json,
       p.publication_sha256,p.db_recorded_at
FROM public.g12_invocation_claims AS c
LEFT JOIN public.g12_invocation_publications AS p ON p.invocation_id=c.invocation_id
WHERE c.environment='demo' AND c.account_uid_sha256=:uid_sha256
  AND (CAST(:invocation_id AS text) IS NULL OR c.invocation_id=:invocation_id)
ORDER BY c.db_claimed_at DESC,c.invocation_id DESC
LIMIT :fetch
""")


class SavedG12EvidenceItemV1(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    invocation_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    report_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{0,95}$")
    instrument_id: str = Field(pattern=r"^[A-Z0-9]{1,16}-USDT-SWAP$")
    direction: Literal["long", "short"]
    claimed_at: datetime
    published_at: datetime | None
    db_recorded_at: datetime | None
    publication_sha256: str | None = Field(pattern=r"^[a-f0-9]{64}$")
    report_sha256: str | None = Field(pattern=r"^[a-f0-9]{64}$")
    files: Literal["NO_PUBLICATION", "NOT_READ", "VERIFIED", "UNAVAILABLE_OR_CHANGED"]


class NativeG12EvidenceReadoutV1(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    schema_version: Literal["ctcc.native_g12_evidence_readout.v1"] = (
        "ctcc.native_g12_evidence_readout.v1"
    )
    database_head: Literal["0057", "0058", "0059"]
    observed_at: datetime
    entries: tuple[SavedG12EvidenceItemV1, ...] = Field(max_length=20)
    truncated: bool
    source_authenticity_verified: Literal[False] = False
    execution_authority: Literal[False] = False
    order_retry_authority: Literal[False] = False

    _utc = field_validator("observed_at")(require_aware)


def _need(condition):
    if condition is not True:
        raise DemoAutomationSafetyError("native_demo_g12_evidence_unavailable")


def _optional_id(value):
    return value is None or (type(value) is str and _ID.fullmatch(value) is not None)


async def _read_scoped_rows(session, uid_sha256, invocation_id, fetch):
    _need(await session.scalar(_READ_ONLY) == "on")
    rows = (
        (
            await session.execute(
                _QUERY,
                {
                    "uid_sha256": uid_sha256,
                    "invocation_id": invocation_id,
                    "fetch": fetch,
                },
            )
        )
        .mappings()
        .all()
    )
    observed_at = await session.scalar(_OBSERVATION)
    _need(await session.scalar(_READ_ONLY) == "on" and len(rows) <= fetch)
    return rows, observed_at


async def _read_held(selection, service, profile, invocation_id, limit):
    factory, engine, names, _ = _factory_pins(selection.factories)
    route = locked._direct_tls_route(engine)
    _need(factory is service.repository.session_factory)
    uid = selection.scope_config.expected_uid
    _need(type(uid) is str and 1 <= len(uid) <= 32)
    uid_sha = sha(canonical(["demo", uid]))
    roles = selection.source_roles_0056
    profile_args = profiles.arguments(profile)
    async with factory() as session, session.begin():
        transaction = session.sync_session.get_transaction()
        writer56._require_same_transaction(session, engine, transaction, **profile_args)
        _need(
            session.autoflush is False
            and not (session.new or session.dirty or session.deleted)
            and all(
                session.get_bind(clause=query) is engine.sync_engine
                for query in (_QUERY, _OBSERVATION, _READ_ONLY)
            )
        )
        await session.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        )
        for setting in roles56.current55._SETTINGS:
            await session.execute(text(setting))
        await session.execute(text("SET LOCAL synchronous_commit = 'on'"))
        first = await roles56._identity_at_0056(session, names[0], **profile_args)
        _need(
            witness56.runtime_witness_0056(first, names, (route,) * 3, **profile_args)
            == (roles.server_incarnation_sha256, roles.role_route_sha256)
        )
        await profiles.require_exact_acl(
            await session.connection(), names, first[3], **profile_args, read_only=True
        )
        await roles56._require_no_effective_demo_fitted_execute(session, names)
        rows, observed_at = await _read_scoped_rows(
            session, uid_sha, invocation_id, limit + 1
        )
        _need(
            await roles56._identity_at_0056(session, names[0], **profile_args) == first
        )
        writer56._require_same_transaction(session, engine, transaction, **profile_args)
        return (
            tuple(
                cold.project_saved_g12(
                    dict(row), uid_sha256=uid_sha, observed_at=observed_at
                )
                for row in rows[:limit]
            ),
            observed_at,
            len(rows) > limit,
        )


async def _project_record(record, settings, attempt_id):
    state = "NO_PUBLICATION"
    if record.publication_sha256 is not None:
        state = "NOT_READ"
        if attempt_id is not None:
            # The operator supplies an opaque attempt directory name, never a path.
            # Both the configured root and its original claim fingerprint are checked.
            verified = await asyncio.to_thread(
                cold.verify_saved_g12_files,
                record,
                settings.okx_demo_native_evidence_root,
                attempt_id,
            )
            state = "VERIFIED" if verified is True else "UNAVAILABLE_OR_CHANGED"
    return SavedG12EvidenceItemV1(
        invocation_id=record.invocation_id,
        report_id=record.report_id,
        instrument_id=record.instrument_id,
        direction=record.direction,
        claimed_at=record.claimed_at,
        published_at=record.published_at,
        db_recorded_at=record.db_recorded_at,
        publication_sha256=record.publication_sha256,
        report_sha256=record.report_sha256,
        files=state,
    )


async def read_native_g12_evidence_v1(
    service, *, limit, invocation_id, attempt_id, operator_token
):
    _NATIVE_GUARD()
    await require_ctcc_token(operator_token)
    settings = caller._service(service)
    _need(
        type(limit) is int
        and 1 <= limit <= 20
        and _optional_id(invocation_id)
        and _optional_id(attempt_id)
        and (attempt_id is None or invocation_id is not None)
        and service._recovered is True
        and service.repository is not None
        and settings.trading_mode == "okx_demo"
        and settings.okx_demo_enabled is True
        and settings.live_trading is False
        and settings.okx_live_enabled is False
        and settings.okx_live_allow_order_writes is False
        and settings.okx_live_auto_execution is False
        and settings.paper_auto_execution is False
    )
    if service._run_lock.locked():
        raise DemoAutomationBusyError("native_demo_run_in_progress")
    selection = factories = None
    async with service._run_lock, asyncio.timeout(20):
        client = OkxDemoPrivateRestClient(settings=settings)
        try:
            with client.pinned_read_session() as lease:
                selection = await selectors._select_configured_demo_runtime_identity_v2(
                    private_client=client,
                    read_session=lease,
                    instrument_ids=(settings.okx_demo_allowed_symbol_list[0],),
                    history_only=True,
                )
                factories = selection.factories
                current = selectors._record(selection)
                head = selectors._runtime_selection_database_head_v2(
                    selection, history_only=True
                )
                _need(head in ("0057", "0058", "0059"))
                profile = selectors._selection_database_profile_0056(selection)
                _need(profiles.head(profile) == head)
                records, observed_at, truncated = await _read_held(
                    selection, service, profile, invocation_id, limit
                )
                entries = []
                for record in records:
                    entries.append(await _project_record(record, settings, attempt_id))
                _need(selectors._record(selection) is current)
                result = NativeG12EvidenceReadoutV1(
                    database_head=head,
                    observed_at=observed_at,
                    entries=tuple(entries),
                    truncated=truncated,
                )
        finally:
            if selection is not None:
                await caller._dispose_selection(selection, factories)
    _NATIVE_GUARD()
    return result


_NATIVE_GUARD = guard.install_native_guards_v1(
    sys.modules[__name__],
    ("read_native_g12_evidence_v1",),
    dependencies=(roles56, witness56, writer56, caller, selectors, profiles, cold),
)
