"""Durable Demo account journal. No settings/global DB, exchange or order API.

All state mutations lock the same scope row BEFORE observing the supplied clock.
Successful persistence is not an authenticated account snapshot or order permit.
"""

import asyncio
import hashlib
import json
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from fractions import Fraction

from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import defer

from app.database.models.qualification_ledger import (
    QualificationAccountScope,
    QualificationReservation,
    QualificationReservationTransition,
)
from app.database.repositories.demo_control import DemoControlRepository
from app.trade_qualification import control_bound_ledger as bound
from app.trade_qualification.demo_control import ControlScope
from app.trade_qualification.event_observation import (
    VERSION as EVENT_OBSERVATION_VERSION,
)
from app.trade_qualification.event_observation import LedgerEventObservation
from app.trade_qualification.hard_risk_caps import (
    BUCKET_SETTLEMENT_CURRENCY,
    MAX_PORTFOLIO_MARGIN_PCT,
    MAX_PORTFOLIO_STOP_RISK_PCT,
    MAX_SINGLE_POSITION_MARGIN_USDT,
    MAX_TRADE_RISK_PCT,
)
from app.trade_qualification.models import require_aware
from app.trade_qualification.reservations import (
    AccountLedgerClaims,
    LedgerScope,
    LedgerScopeState,
    QualificationLedgerError,
    ReservationReceipt,
    ReservationRequestV2,
    ReservationRequestV3,
    RiskCoverage,
    canonical,
    checked,
    checked_bootstrap,
    checked_reservation_request,
    claim_stamps,
    decode,
    decode_reservation_request,
    digest,
    prepare_reservation,
    reservation_id,
    validate_claims,
)
from app.trade_qualification.service import _plain
from app.trade_qualification.submission_intent import (
    SubmissionExecutionBinding,
    build_submission_intent,
    replay_submission_intent,
)

_NATIVE_V2_KEY = object()


def _canonical_json_sha256(value: str) -> str:
    """Hash canonical JSON already emitted or verified by the caller."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


_CONTROL_RESERVATION_READBACK_DB_TIMEOUT_MS = 5000
_CONTROL_RESERVATION_READBACK_CANCEL_AFTER_SECONDS = 10


@dataclass(frozen=True, slots=True, repr=False)
class LedgerCaptureCheckpoint:
    """Observed DB read under the existing account lock; not account authority."""

    state: LedgerScopeState
    observed_at: datetime
    received_at: datetime
    state_sha256: str


@dataclass(frozen=True, slots=True, repr=False)
class LedgerBootstrapCheckpoint:
    """Real local journal observation, including explicit uninitialized state.

    A zero local revision is not a zero balance or a complete account. This
    separate type is never accepted by the existing portfolio materializer.
    """

    state: LedgerScopeState
    observed_at: datetime
    received_at: datetime
    state_sha256: str

    @property
    def account_initialized(self):
        return self.state.account_revision > 0

    @property
    def execution_authority(self):
        return False


@dataclass(frozen=True, slots=True, repr=False)
class PortfolioLocalCheckpoint:
    """Read-only all-currency/local-storage observation; never a source owner."""

    document_json: bytes
    observed_at: datetime
    received_at: datetime

    @property
    def state_sha256(self):
        return hashlib.sha256(self.document_json).hexdigest()

    @property
    def known_flat(self):
        return not json.loads(self.document_json)["blocking_reasons"]


@dataclass(frozen=True, slots=True, repr=False)
class _ConsumedEventJournalInspection:
    """Observed UID journal rows and chains; no completeness/order authority.

    Even an exact current scan cannot prove that no history was removed before
    the read, or that a separate legacy/exchange route never traded an event.
    """

    consumed_event_keys: frozenset[str]
    document_json: bytes
    observed_at: datetime
    received_at: datetime

    @property
    def sha256(self):
        return hashlib.sha256(self.document_json).hexdigest()

    @property
    def execution_authority(self):
        return False


def _portfolio_checkpoint_wire(value, depth=0):
    if depth > 16:
        raise QualificationLedgerError("portfolio_checkpoint_depth_bound")
    kind = type(value)
    if kind is dict and len(value) <= 4096 and all(type(key) is str for key in value):
        return {
            key: _portfolio_checkpoint_wire(item, depth + 1)
            for key, item in value.items()
        }
    if kind in (tuple, list) and len(value) <= 4096:
        return [_portfolio_checkpoint_wire(item, depth + 1) for item in value]
    if kind is datetime:
        return require_aware(value).isoformat()
    if kind is Decimal and value.is_finite():
        return str(value)
    if value is None or kind in (str, int, bool):
        return value
    raise QualificationLedgerError("portfolio_checkpoint_scalar_invalid")


def _checkpoint_credential_session_binding(details):
    """Retain the original mirror value while denying an absent/invalid pin."""
    value = (
        details.get("credential_session_binding_id") if type(details) is dict else None
    )
    return value, (
        type(value) is str
        and len(value) == 64
        and all(char in "0123456789abcdef" for char in value)
    )


async def _require_event_journal_session(session):
    state = (
        await session.execute(
            text(
                "SELECT current_setting('session_replication_role'), "
                "current_setting('search_path')"
            )
        )
    ).one()
    if tuple(state) != ("origin", "pg_catalog, public, pg_temp"):
        raise QualificationLedgerError("event_ledger_session_guards_invalid")


# SHA256 of the exact PostgreSQL prosrc bytes installed by DB0017 and the
# DB0027 upgrade. These are reviewed source identities, not values learned
# from the database being checked. DB0027 replaces only the reservation guard.
# Function ownership is deployment-specific and must be audited with grants;
# it cannot be pinned to a portable role name here.
_EVENT_GUARD_FUNCTIONS = {
    "qualification_ledger_immutable": (
        "14fe6a29f274ba10141a2ecdfbc40e4dc6e4014421f338f76a39352670e48649",
        (),
    ),
    "qualification_scope_update": (
        "5702017eafabb70375bb0495e521d2632e090b739f257a2ae4cbaeb77f55ab6d",
        (),
    ),
    "qualification_reservation_update": (
        "20a50d222337c9b544bf20f34d31e1b6e8ad9816738a3f1c0eedd9594265d3fc",
        ("search_path=pg_catalog, pg_temp",),
    ),
}


def _event_journal_schema_mismatch_detail(trigger_rows, required, unique_rows):
    """Bounded catalog diagnosis using only expected schema identifiers.

    Never include observed function names, columns, rows, or SQL error text in
    the rejection: a failed retention check is still a hard denial.
    """
    issues = []
    for (table, trigger), (kind, function) in sorted(required.items()):
        matches = [row for row in trigger_rows if (row[0], row[1]) == (table, trigger)]
        if not matches:
            issues.append(f"{table}.{trigger}=missing")
            continue
        if any(
            row[2] == "O"
            and row[3] == kind
            and row[4] == function
            and row[5] == 0
            and row[6] == "public"
            and row[7] is True
            for row in matches
        ):
            continue
        row = matches[0]
        reasons = []
        if row[2] != "O":
            reasons.append("not_origin_enabled")
        if row[3] != kind:
            reasons.append("event_type_mismatch")
        if row[4] != function:
            reasons.append("function_mismatch")
        if row[5] != 0:
            reasons.append("function_arity_mismatch")
        if row[6] != "public":
            reasons.append("function_schema_mismatch")
        if row[7] is not True:
            reasons.append("function_identity_mismatch")
        issues.append(f"{table}.{trigger}={'+'.join(reasons) or 'mismatch'}")

    expected_unique = (False, True, "environment,account_id,original_event_key")
    if not unique_rows:
        unique_status = "missing"
    elif len(unique_rows) != 1:
        unique_status = "row_count_mismatch"
    else:
        observed = unique_rows[0]
        reasons = []
        if observed[0] is not False:
            reasons.append("deferrability_mismatch")
        if observed[1] is not True:
            reasons.append("validation_mismatch")
        if observed[2] != expected_unique[2]:
            reasons.append("columns_mismatch")
        unique_status = "+".join(reasons) or "valid"
    return f"triggers={','.join(issues) or 'valid'};uid_unique={unique_status}"


async def _read_event_journal_schema_rows(session):
    """Read the fixed ledger schema without choosing a deployment contract."""
    # pg_trigger.tgenabled is PostgreSQL's internal "char". Project it as SQL
    # text before applying the exact origin-enabled requirement in Python.
    trigger_rows = (
        await session.execute(
            text(
                "SELECT tab.relname, tg.tgname, tg.tgenabled::text, tg.tgtype, "
                "proc.proname, proc.pronargs, proc_ns.nspname, "
                "proc.oid=pg_catalog.to_regprocedure('public.' || proc.proname || '()') "
                "FROM pg_catalog.pg_trigger tg "
                "JOIN pg_catalog.pg_class tab ON tab.oid=tg.tgrelid "
                "JOIN pg_catalog.pg_namespace ns ON ns.oid=tab.relnamespace "
                "JOIN pg_catalog.pg_proc proc ON proc.oid=tg.tgfoid "
                "JOIN pg_catalog.pg_namespace proc_ns ON proc_ns.oid=proc.pronamespace "
                "WHERE ns.nspname='public' AND NOT tg.tgisinternal "
                "AND tab.relname IN ('qualification_account_scopes', "
                "'qualification_reservations', "
                "'qualification_reservation_transitions')"
            )
        )
    ).all()
    unique = (
        await session.execute(
            text(
                "SELECT con.condeferrable, con.convalidated, "
                "array_to_string(array_agg(att.attname ORDER BY ord_key.ordinality), ',') "
                "FROM pg_catalog.pg_constraint con "
                "JOIN pg_catalog.pg_class tab ON tab.oid=con.conrelid "
                "JOIN pg_catalog.pg_namespace ns ON ns.oid=tab.relnamespace "
                "JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS ord_key(attnum, ordinality) ON true "
                "JOIN pg_catalog.pg_attribute att ON att.attrelid=tab.oid AND att.attnum=ord_key.attnum "
                "WHERE ns.nspname='public' AND tab.relname='qualification_reservations' "
                "AND con.conname='uq_qualification_reservations_uid_event' "
                "AND con.contype='u' "
                "GROUP BY con.oid, con.condeferrable, con.convalidated"
            )
        )
    ).all()
    unique_rows = [tuple(row) for row in unique]
    function_rows = (
        await session.execute(
            text(
                "SELECT proc.proname, "
                "pg_catalog.encode(pg_catalog.sha256("
                "pg_catalog.convert_to(proc.prosrc,'UTF8')),'hex'), "
                "lang.lanname, proc.provolatile::text, proc.prosecdef, "
                "proc.proconfig, proc.prokind::text, "
                "proc.prorettype=pg_catalog.to_regtype('pg_catalog.trigger'), "
                "proc.pronargs "
                "FROM pg_catalog.pg_proc proc "
                "JOIN pg_catalog.pg_namespace ns ON ns.oid=proc.pronamespace "
                "JOIN pg_catalog.pg_language lang ON lang.oid=proc.prolang "
                "WHERE ns.nspname='public' "
                "AND proc.proname IN ('qualification_ledger_immutable', "
                "'qualification_scope_update', 'qualification_reservation_update') "
                "AND proc.pronargs=0"
            )
        )
    ).all()
    return trigger_rows, unique_rows, function_rows


def _check_event_journal_schema_rows(
    trigger_rows, unique_rows, function_rows, expected_functions
):
    guards = {
        (table, trigger): (kind, function)
        for table, trigger, enabled, kind, function, nargs, function_schema, oid_match in trigger_rows
        if enabled == "O"
        and nargs == 0
        and function_schema == "public"
        and oid_match is True
    }
    immutable = "qualification_ledger_immutable"
    required = {
        ("qualification_account_scopes", "qualification_scope_no_delete"): (
            11,
            immutable,
        ),
        ("qualification_account_scopes", "qualification_scope_no_truncate"): (
            34,
            immutable,
        ),
        ("qualification_account_scopes", "qualification_scope_update_guard"): (
            19,
            "qualification_scope_update",
        ),
        ("qualification_reservations", "qualification_reservation_no_delete"): (
            11,
            immutable,
        ),
        ("qualification_reservations", "qualification_reservation_no_truncate"): (
            34,
            immutable,
        ),
        ("qualification_reservations", "qualification_reservation_update_guard"): (
            19,
            "qualification_reservation_update",
        ),
        (
            "qualification_reservation_transitions",
            "qualification_transition_immutable",
        ): (27, immutable),
        (
            "qualification_reservation_transitions",
            "qualification_transition_no_truncate",
        ): (34, immutable),
    }
    function_status = {}
    for (
        name,
        source_sha256,
        language,
        volatility,
        security_definer,
        settings,
        kind,
        returns_trigger,
        arity,
    ) in function_rows:
        expected = expected_functions.get(name)
        if expected is None:
            continue
        config = (
            tuple(settings)
            if type(settings) in (list, tuple)
            else (() if settings is None else None)
        )
        function_status.setdefault(name, []).append(
            source_sha256 == expected[0]
            and config == expected[1]
            and language == "plpgsql"
            and volatility == "v"
            and security_definer is False
            and kind == "f"
            and returns_trigger is True
            and arity == 0
        )
    function_issues = tuple(
        name for name in expected_functions if function_status.get(name) != [True]
    )
    if (
        any(guards.get(key) != function for key, function in required.items())
        or unique_rows != [(False, True, "environment,account_id,original_event_key")]
        or function_issues
    ):
        detail = _event_journal_schema_mismatch_detail(
            trigger_rows, required, unique_rows
        )
        detail += ";functions=" + (",".join(function_issues) or "valid")
        raise QualificationLedgerError(
            f"event_ledger_schema_retention_invalid:{detail}"
        )


async def _require_event_journal_schema(session):
    trigger_rows, unique_rows, function_rows = await _read_event_journal_schema_rows(
        session
    )
    expected_functions = _EVENT_GUARD_FUNCTIONS
    # Only an explicitly new body enters actual55 metadata admission. The old
    # literal map and all old54 behavior remain unchanged.
    from app.domain import native_filled_flat_closure_schema_v55 as native_closure55

    if any(
        row[0] == native_closure55.FUNCTION
        and row[1] == native_closure55.CURRENT_BODY_SHA256
        for row in function_rows
    ):
        from app.database.repositories.native_zero_fok_event_schema_v55 import (
            require_actual_zero_fok_event_schema_v55,
        )

        await require_actual_zero_fok_event_schema_v55(session)
        expected_functions = {
            **_EVENT_GUARD_FUNCTIONS,
            native_closure55.FUNCTION: (
                native_closure55.CURRENT_BODY_SHA256,
                ("search_path=pg_catalog, pg_temp",),
            ),
        }
    _check_event_journal_schema_rows(
        trigger_rows, unique_rows, function_rows, expected_functions
    )


def _account_uid_lock_key(scope):
    scope = checked(scope, LedgerScope)
    lock_bytes = hashlib.sha256(
        (
            "ctcc-qualification-account-v1\0"
            + scope.environment
            + "\0"
            + scope.account_id
        ).encode("ascii")
    ).digest()[:8]
    return int.from_bytes(lock_bytes, "big", signed=True)


async def _require_event_journal_write_schema(session, scope):
    """Pin the UID/event uniqueness and tombstone guards through a write.

    A normal SELECT of the catalogs alone would allow a concurrent ALTER TABLE
    between inspection and the reservation/intent commit. ROW EXCLUSIVE locks
    coexist with other ordinary writers, but exclude trigger/constraint DDL.
    Acquire the account UID advisory lock before the table locks, matching
    journal readers. A writer waiting for that UID must not hold ROW EXCLUSIVE
    while a reader waits for the same UID and then requests SHARE NOWAIT.
    READ COMMITTED must be set before the first SQL read so the post-lock
    catalog check sees DDL committed while the table lock was acquired.
    """
    if session.get_bind().dialect.name != "postgresql":
        raise QualificationLedgerError("event_ledger_postgresql_required")
    scope = checked(scope, LedgerScope)
    await session.execute(text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED"))
    await session.execute(text("SET LOCAL search_path TO pg_catalog, public, pg_temp"))
    await _require_event_journal_session(session)
    await session.execute(
        select(func.pg_advisory_xact_lock(_account_uid_lock_key(scope)))
    )
    await session.execute(
        text(
            "LOCK TABLE public.qualification_account_scopes, "
            "public.qualification_reservations, "
            "public.qualification_reservation_transitions "
            "IN ROW EXCLUSIVE MODE NOWAIT"
        )
    )
    await _require_event_journal_schema(session)


class QualificationLedgerRepository:
    def __init__(self, session_factory, *, clock):
        self.session_factory = session_factory
        self.clock = clock

    @staticmethod
    def _keys(scope):
        scope = checked(scope, LedgerScope)
        return {
            "environment": scope.environment,
            "account_id": scope.account_id,
            "settlement_currency": scope.settlement_currency,
        }

    async def _locked(self, session, scope, *, create=False):
        keys = self._keys(scope)
        # Account UID, not settlement currency, is the concurrency boundary.
        # A deterministic signed bigint avoids Python's process-randomized hash.
        # Acquire before every scope row lock, including reconciliation/readback.
        await session.execute(
            select(func.pg_advisory_xact_lock(_account_uid_lock_key(scope)))
        )
        if create:
            await session.execute(
                pg_insert(QualificationAccountScope)
                .values(
                    **keys,
                    account_revision=0,
                    ledger_revision=0,
                )
                .on_conflict_do_nothing()
            )
        row = await session.scalar(
            select(QualificationAccountScope)
            .filter_by(
                **keys,
            )
            .with_for_update()
        )
        if row is None:
            raise QualificationLedgerError("ledger_scope_missing")
        return row

    def _now(self, row):
        now = self.clock()
        if type(now) is not datetime:
            raise QualificationLedgerError("exact_ledger_clock_required")
        now = require_aware(now)
        # The first insert uses a DB default timestamp; replace with explicit
        # injected logical clock before publishing its first claims revision.
        if row.ledger_revision and now < require_aware(row.updated_at):
            raise QualificationLedgerError("ledger_clock_regressed")
        return now

    def _late_guard(self, row, request, claims):
        """Last sampled pre-commit clock, not a promise about commit/fill time.

        Called after receipt construction and SQL flush while still holding the
        scope lock. Failure rolls back every reservation/consume/journal write.
        All objects here were already strictly copied and economically replayed.
        """
        now = self._now(row)
        origin = request.origin
        if not origin.publication_completed_at < now < origin.deadline:
            raise QualificationLedgerError("ledger_late_expiry")
        policy = origin.evidence.pre_evidence.policy
        quote = request.quote
        quote_age = timedelta(seconds=policy.economics.maximum_quote_age_seconds)
        if any(
            now - value > quote_age
            for value in (
                quote.quote_time,
                quote.mark_time,
                quote.funding_time,
                quote.received_at,
            )
        ):
            raise QualificationLedgerError("ledger_late_quote_stale")
        account_age = timedelta(seconds=policy.portfolio.max_age_seconds)
        instrument = request.risk_inputs.instrument
        sources = (*claim_stamps(claims), instrument)
        if any(
            now - item.observed_at > account_age or now - item.received_at > account_age
            for item in sources
        ):
            raise QualificationLedgerError("ledger_late_account_stale")

    @staticmethod
    def _revision(actual, expected):
        if type(expected) is not int or expected < 0 or actual != expected:
            raise QualificationLedgerError("ledger_revision_conflict")

    @staticmethod
    def _claims(row):
        if row.claims_json is None:
            raise QualificationLedgerError("ledger_account_claims_missing")
        claims = decode(row.claims_json, AccountLedgerClaims)
        if digest(claims) != row.claims_sha256:
            raise QualificationLedgerError("ledger_claim_digest_mismatch")
        return claims

    @staticmethod
    def _require_owned_account_revision(claims):
        """Do not promote a caller-written revision to an authenticated source.

        ``reconcile_scope`` stores validated claims under the UID lock, but the
        scope row has no collector-owned source receipt or issuer binding. Even
        complete stamps and a matching claims hash remain caller assertions.
        A later positive R7 issuer must not make those rows operational: a
        separate reviewed source issuer and durable lineage are required first.
        """
        checked(claims, AccountLedgerClaims)
        raise QualificationLedgerError("ledger_owned_account_revision_missing")

    @staticmethod
    def _set_claims(row, claims, now):
        if row.claims_json is not None:
            previous = QualificationLedgerRepository._claims(row)
            if claims.reconciliation_id == previous.reconciliation_id:
                raise QualificationLedgerError("ledger_reconciliation_reused")
            for old, new in zip(
                claim_stamps(previous), claim_stamps(claims), strict=True
            ):
                if (
                    new.observed_at < old.observed_at
                    or new.received_at < old.received_at
                ):
                    raise QualificationLedgerError("ledger_claim_clock_regressed")
        else:
            row.created_at = now
        row.claims_json = canonical(claims)
        row.claims_sha256 = digest(claims)
        row.account_revision += 1
        row.ledger_revision += 1
        row.updated_at = now

    @staticmethod
    def _receipt(row, scope_row):
        scope = LedgerScope(
            environment=row.environment,
            account_id=row.account_id,
            settlement_currency=row.settlement_currency,
        )
        coverage = decode(row.coverage_json, RiskCoverage)
        if (coverage.risk_amount, coverage.margin_amount, coverage.notional_amount) != (
            row.risk_amount,
            row.margin_amount,
            row.notional_amount,
        ):
            raise QualificationLedgerError("ledger_persisted_amount_mismatch")
        return ReservationReceipt(
            scope=scope,
            reservation_id=row.reservation_id,
            original_event_key=row.original_event_key,
            report_id=row.report_id,
            instrument_id=row.instrument_id,
            direction=row.direction,
            correlation_group=row.correlation_group,
            request_sha256=row.request_sha256,
            coverage=coverage,
            state=row.state,
            state_revision=row.state_revision,
            account_revision=scope_row.account_revision,
            ledger_revision=scope_row.ledger_revision,
            created_at=row.created_at,
            updated_at=row.updated_at,
            deadline=row.deadline,
        )

    async def _active(self, session, scope, scope_row):
        rows = (
            await session.scalars(
                select(QualificationReservation)
                .options(defer(QualificationReservation.request_json))
                .filter_by(
                    **self._keys(scope),
                )
                .where(QualificationReservation.state != "reconciled_flat")
                .order_by(
                    QualificationReservation.reservation_id,
                )
                .limit(2049)
            )
        ).all()
        if len(rows) > 2048:
            raise QualificationLedgerError("ledger_active_limit")
        return tuple(self._receipt(row, scope_row) for row in rows)

    async def _state(self, session, scope, row):
        return LedgerScopeState(
            scope=scope,
            account_revision=row.account_revision,
            ledger_revision=row.ledger_revision,
            claims_sha256=row.claims_sha256,
            active=await self._active(session, scope, row),
        )

    async def reconcile_scope(self, claims, *, expected_revision):
        claims = checked(claims, AccountLedgerClaims)
        async with self.session_factory() as session, session.begin():
            row = await self._locked(session, claims.scope, create=True)
            self._revision(row.ledger_revision, expected_revision)
            now = self._now(row)
            validate_claims(claims, now)
            self._set_claims(row, claims, now)
            await session.flush()
            return await self._state(session, claims.scope, row)

    async def read_scope(self, scope):
        scope = checked(scope, LedgerScope)
        async with self.session_factory() as session, session.begin():
            row = await self._locked(session, scope)
            return await self._state(session, scope, row)

    @staticmethod
    async def _event_rows_locked(session, scope, event_key):
        """Caller holds the UID lock; only this key, every currency/state.

        Two rows are enough to reject a legacy cross-currency collision. Large
        request payloads and the account's lifetime event set are not loaded.
        """
        reservation_id(scope, event_key)  # Exact scope/key validation only.
        return (
            await session.scalars(
                select(QualificationReservation)
                .options(defer(QualificationReservation.request_json))
                .where(
                    QualificationReservation.environment == scope.environment,
                    QualificationReservation.account_id == scope.account_id,
                    QualificationReservation.original_event_key == event_key,
                )
                .order_by(
                    QualificationReservation.settlement_currency,
                    QualificationReservation.reservation_id,
                )
                .limit(2)
            )
        ).all()

    async def read_event_observation(self, scope, event_key, *, db_timeout_ms=None):
        """Measured exact UID/event lookup, retaining terminal tombstones.

        Read-only diagnostic, never an absence permit or issuer input. A bound
        reserve independently repeats the same query inside its transaction.
        Missing scopes/conflicts are errors, never an invented empty result.
        The NOWAIT journal lock and schema check make this one read reject
        concurrent direct writers and missing tombstone-retention guards;
        neither establishes that earlier history was never removed. The optional
        per-statement DB timeout is used only by control-bound reserve readback.
        """
        if db_timeout_ms is not None and (
            type(db_timeout_ms) is not int or not 1 <= db_timeout_ms <= 30000
        ):
            raise QualificationLedgerError("ledger_event_observation_timeout_invalid")
        scope = checked_bootstrap(scope, LedgerScope)
        reservation_id(scope, event_key)
        monotonic_started = time.monotonic_ns()
        started = self.clock()
        if type(started) is not datetime:
            raise QualificationLedgerError("exact_ledger_clock_required")
        started = require_aware(started)
        async with self.session_factory() as session, session.begin():
            if session.get_bind().dialect.name != "postgresql":
                raise QualificationLedgerError("event_ledger_postgresql_required")
            await session.execute(
                text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            )
            await session.execute(
                text("SET LOCAL search_path TO pg_catalog, public, pg_temp")
            )
            if db_timeout_ms is not None:
                # Transaction-local server limits end advisory-lock waits and
                # each read statement. The default diagnostic remains unchanged.
                await session.execute(
                    text(
                        "SELECT pg_catalog.set_config('lock_timeout', :deadline, true), "
                        "pg_catalog.set_config('statement_timeout', :deadline, true)"
                    ),
                    {"deadline": f"{db_timeout_ms}ms"},
                )
            await _require_event_journal_session(session)
            row = await self._locked(session, scope)
            await session.execute(
                text(
                    "LOCK TABLE public.qualification_account_scopes, "
                    "public.qualification_reservations, "
                    "public.qualification_reservation_transitions "
                    "IN SHARE MODE NOWAIT"
                )
            )
            await _require_event_journal_schema(session)
            observed = self._now(row)
            records = await self._event_rows_locked(session, scope, event_key)
            if len(records) > 1:
                raise QualificationLedgerError("ledger_uid_event_scope_collision")
            matched = None
            if records:
                record = records[0]
                if (
                    record.environment,
                    record.account_id,
                    record.original_event_key,
                ) != (scope.environment, scope.account_id, event_key):
                    raise QualificationLedgerError("ledger_event_row_scope_invalid")
                actual_scope = LedgerScope(
                    environment=record.environment,
                    account_id=record.account_id,
                    settlement_currency=record.settlement_currency,
                )
                actual_row = (
                    row
                    if actual_scope == scope
                    else await self._locked(session, actual_scope)
                )
                if (
                    actual_row.account_revision < 1
                    or actual_row.ledger_revision < actual_row.account_revision
                    or require_aware(actual_row.updated_at) > observed
                ):
                    raise QualificationLedgerError("ledger_event_actual_scope_invalid")
                matched = self._receipt(record, actual_row)
            received = self._now(row)
            monotonic_received = time.monotonic_ns()
            try:
                result = LedgerEventObservation.model_validate(
                    {
                        "contract_version": EVENT_OBSERVATION_VERSION,
                        "scope": _plain(scope),
                        "original_event_key": event_key,
                        "account_revision": row.account_revision,
                        "ledger_revision": row.ledger_revision,
                        "matched": None if matched is None else _plain(matched),
                        "request_started_at": started,
                        "observed_at": observed,
                        "received_at": received,
                        "monotonic_started_ns": monotonic_started,
                        "monotonic_received_ns": monotonic_received,
                    },
                    strict=True,
                )
                _ = result.canonical_json  # Enforce the bounded detached schema.
            except (ValueError, TypeError):
                raise QualificationLedgerError(
                    "ledger_event_observation_invalid"
                ) from None
        return result

    async def _inspect_owned_original_local_events_v13(self, binding, *, key):
        """Finite local CTCC UID/event observation for one real held prefix.

        The old diagnostic reader and all history/completeness semantics stay
        unchanged. This fixed native purpose accepts no scope/checkpoint/clock
        from callers, grants no reservation, and never writes financial claims.
        """
        from app.domain.source_primitives import canonical as source_canonical
        from app.trade_qualification import owned_current_original_prefix_v1 as original
        from app.trade_qualification.demo_control import document as control_document

        context = original._local_journal_context_v13(binding, key=key)
        factory, scope, checkpoint_sha256, deadline = context
        if (
            self.session_factory is not factory
            or self.clock is not original._local_gate_clock_v13
        ):
            raise QualificationLedgerError("owned_local_event_native_context_required")

        def current():
            if original._local_journal_context_v13(binding, key=key) != context:
                raise QualificationLedgerError("owned_local_event_context_changed")

        async with factory() as session, session.begin():
            if session.get_bind().dialect.name != "postgresql":
                raise QualificationLedgerError("event_ledger_postgresql_required")
            budget = min(1000, int((deadline - self.clock()).total_seconds() * 1000))
            if budget <= 0:
                raise QualificationLedgerError("owned_local_event_original_expiry")
            for statement in (
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
                "SET LOCAL search_path TO pg_catalog, public, pg_temp",
                "SET LOCAL TIME ZONE 'UTC'",
            ):
                await session.execute(text(statement))
                current()
            await session.execute(
                text(
                    "SELECT set_config('lock_timeout',:value,true), set_config('statement_timeout',:value,true)"
                ),
                {"value": f"{budget}ms"},
            )
            current()
            # Same native ordering as final control-bound reservation:
            # UID -> Control row -> qualification scope (UID lock reentrant).
            control, event_sha256 = await DemoControlRepository.read_in_transaction(
                session, ControlScope(scope.environment, scope.account_id)
            )
            current()
            selected = await self._locked(session, scope)
            current()
            checkpoint = await self._bootstrap_checkpoint(session, scope, selected)
            current()
            if checkpoint.state_sha256 != checkpoint_sha256:
                raise QualificationLedgerError(
                    "owned_local_event_capture_checkpoint_changed"
                )
            observed = await self._inspect_prospective_event_journal_locked(
                session, scope, selected
            )
            current()
            if type(observed) is not _ConsumedEventJournalInspection:
                raise QualificationLedgerError(
                    "owned_local_event_exact_observation_required"
                )
            control_wire = source_canonical(
                {"state": control_document(control), "event_sha256": event_sha256}
            )
        current()  # Independent native source fence after transaction exit.
        return observed, control_wire

    async def _inspect_native_original55_local_events_v2(self, binding, *, key):
        """Actual original G6, after the genuine issuer's own transition.

        The source CURRENT checkpoint is retained unchanged in native custody.
        The issuer wrapper proves exactly that source's own issued row/claims
        and revisions; no arbitrary newer checkpoint is substituted here.
        """
        from app.database.repositories import native_issuer_transaction
        from app.database.repositories.demo_control_current55_v2 import (
            DemoControlRepositoryV2,
        )
        from app.domain.source_primitives import canonical as source_canonical
        from app.trade_qualification import native_account_risk_assembly_v1 as native
        from app.trade_qualification import (
            native_original_local_current55_v2 as original,
        )
        from app.trade_qualification.demo_control import document as control_document

        record, source = original._journal_context_v2(binding, key=key)
        scope, deadline = record["scope"], record["deadline"]
        if (
            self.session_factory is not source.session_factory
            or self.clock is not original._clock
        ):
            raise QualificationLedgerError("native_original55_journal_context_required")

        def current():
            actual_record, actual = original._journal_context_v2(binding, key=key)
            if (
                actual_record is not record
                or actual.source_generation is not source.source_generation
                or actual.session_factory is not source.session_factory
                or actual.control_expectation != source.control_expectation
                or actual.database_head != source.database_head
                or actual.writer_role_oid != source.writer_role_oid
                or actual_record["scope"] != scope
                or actual_record["deadline"] != deadline
            ):
                raise QualificationLedgerError(
                    "native_original55_journal_context_changed"
                )

        async with source.session_factory() as session, session.begin():
            budget = min(1000, int((deadline - self.clock()).total_seconds() * 1000))
            if budget <= 0:
                raise QualificationLedgerError("native_original55_original_expired")
            for statement in (
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
                "SET LOCAL search_path TO pg_catalog, public, pg_temp",
                "SET LOCAL TIME ZONE 'UTC'",
                "SET LOCAL synchronous_commit='on'",
            ):
                await session.execute(text(statement))
                current()
            await session.execute(
                text(
                    "SELECT pg_catalog.set_config('statement_timeout',:value,true),"
                    "pg_catalog.set_config('lock_timeout',:value,true)"
                ),
                {"value": str(budget)},
            )
            current()
            await native_issuer_transaction.require_actual_issued_writer_v1(
                session,
                database_head=source.database_head,
                role_oid=source.writer_role_oid,
            )
            current()
            control_scope = ControlScope(scope.environment, scope.account_id)
            if source.database_head == "0056":
                (
                    state,
                    event,
                ) = await native_issuer_transaction.read_actual_issuer_control_0056(
                    session, control_scope
                )
            elif source.database_head in ("0057", "0058"):
                (
                    state,
                    event,
                ) = await native_issuer_transaction.read_actual_issuer_control_0056(
                    session, control_scope, database_head=source.database_head
                )
            else:
                state, event = await DemoControlRepositoryV2.read_in_transaction(
                    session, control_scope
                )
            current()
            selected = await self._locked(session, scope)
            current()
            claims = await native.require_issued_original_revision_locked_v2(
                record["issued_handle"],
                session=session,
                scope_row=selected,
                control_state=state,
                control_event_sha256=event,
                key=key,
            )
            current()
            if claims.scope != scope:
                raise QualificationLedgerError("native_original55_issued_scope_changed")
            bound.guard_current_control(
                state, event, source.control_expectation, scope, now=self._now(selected)
            )
            observed = await self._inspect_prospective_event_journal_locked(
                session, scope, selected
            )
            current()
            if type(observed) is not _ConsumedEventJournalInspection:
                raise QualificationLedgerError(
                    "native_original55_exact_journal_required"
                )
            control_wire = source_canonical(
                {"state": control_document(state), "event_sha256": event}
            )
        current()
        return observed, control_wire

    async def inspect_consumed_event_journal(self, scope):
        """Inspect bounded UID rows and their transition chains, fail closed.

        The UID lock serializes controlled writers across settlement currencies.
        A NOWAIT SHARE lock prevents direct SQL mutation of the three journal
        tables during fresh READ COMMITTED scans. A busy unrelated writer denies
        inspection instead of supplying a stale or mixed snapshot. Terminal
        tombstones count as consumed. The receipt does not assert historical
        completeness and is not a G6 PASS input or submit permit.
        """
        scope = checked_bootstrap(scope, LedgerScope)
        async with self.session_factory() as session, session.begin():
            if session.get_bind().dialect.name != "postgresql":
                raise QualificationLedgerError("event_ledger_postgresql_required")
            await session.execute(
                text("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            )
            await session.execute(
                text("SET LOCAL search_path TO pg_catalog, public, pg_temp")
            )
            await _require_event_journal_session(session)
            selected = await self._locked(session, scope)
            await session.execute(
                text(
                    "LOCK TABLE public.qualification_account_scopes, "
                    "public.qualification_reservations, "
                    "public.qualification_reservation_transitions "
                    "IN SHARE MODE NOWAIT"
                )
            )
            await _require_event_journal_schema(session)
            observed = self._now(selected)
            if selected.account_revision < 1 or self._claims(selected).scope != scope:
                raise QualificationLedgerError("event_ledger_account_scope_unverified")
            return await self._inspect_event_journal_rows_locked(
                session, scope, selected, observed
            )

    async def _inspect_event_journal_rows_locked(
        self, session, scope, selected, observed
    ):
        """Sole existing UID-wide chain validator, in an already fenced transaction."""
        payload_bytes = await session.scalar(
            select(
                func.coalesce(
                    func.sum(func.octet_length(QualificationReservation.request_json)),
                    0,
                )
            ).where(
                QualificationReservation.environment == scope.environment,
                QualificationReservation.account_id == scope.account_id,
            )
        )
        if type(payload_bytes) is not int or payload_bytes > 32 * 1024 * 1024:
            raise QualificationLedgerError("event_ledger_request_payload_bound")
        records = (
            await session.execute(
                select(
                    QualificationReservation.reservation_id,
                    QualificationReservation.environment,
                    QualificationReservation.account_id,
                    QualificationReservation.settlement_currency,
                    QualificationReservation.original_event_key,
                    QualificationReservation.state,
                    QualificationReservation.state_revision,
                    QualificationReservation.request_json,
                    QualificationReservation.request_sha256,
                    QualificationReservation.coverage_json,
                    QualificationReservation.risk_amount,
                    QualificationReservation.margin_amount,
                    QualificationReservation.notional_amount,
                    QualificationReservation.created_at,
                    QualificationReservation.updated_at,
                    QualificationReservation.deadline,
                )
                .where(
                    QualificationReservation.environment == scope.environment,
                    QualificationReservation.account_id == scope.account_id,
                )
                .order_by(QualificationReservation.original_event_key)
                .limit(2049)
            )
        ).all()
        if len(records) > 2048:
            raise QualificationLedgerError("event_ledger_uid_event_bound")
        ids = [record.reservation_id for record in records]
        transitions = (
            (
                await session.scalars(
                    select(QualificationReservationTransition)
                    .where(QualificationReservationTransition.reservation_id.in_(ids))
                    .order_by(
                        QualificationReservationTransition.reservation_id,
                        QualificationReservationTransition.state_revision,
                    )
                    .limit(8193)
                )
            ).all()
            if ids
            else []
        )
        if len(transitions) > 8192:
            raise QualificationLedgerError("event_ledger_transition_bound")
        by_id = {rid: [] for rid in ids}
        for transition in transitions:
            if transition.reservation_id not in by_id:
                raise QualificationLedgerError("event_ledger_transition_scope_invalid")
            by_id[transition.reservation_id].append(transition)
        keys = set()
        states = {
            name: 0 for name in ("reserved", "consumed", "uncertain", "reconciled_flat")
        }
        row_witness = []
        journal_witness = []
        allowed = {
            "reserved": frozenset({"consumed", "uncertain", "reconciled_flat"}),
            "consumed": frozenset({"uncertain"}),
            "uncertain": frozenset(),
            "reconciled_flat": frozenset(),
        }
        for record in records:
            actual_scope = LedgerScope(
                environment=record.environment,
                account_id=record.account_id,
                settlement_currency=record.settlement_currency,
            )
            created = require_aware(record.created_at)
            updated = require_aware(record.updated_at)
            deadline = require_aware(record.deadline)
            if (
                record.original_event_key in keys
                or record.reservation_id
                != reservation_id(actual_scope, record.original_event_key)
                or record.state not in states
                or type(record.state_revision) is not int
                or not 1 <= record.state_revision <= 4
                or not created <= updated <= observed
                or not created < deadline
            ):
                raise QualificationLedgerError("event_ledger_reservation_invalid")
            if _canonical_json_sha256(record.request_json) != record.request_sha256:
                raise QualificationLedgerError("event_ledger_request_digest_mismatch")
            request = decode_reservation_request(record.request_json)
            coverage = decode(record.coverage_json, RiskCoverage)
            if (
                request.scope != actual_scope
                or request.origin.original_event_key != record.original_event_key
                or (
                    coverage.risk_amount,
                    coverage.margin_amount,
                    coverage.notional_amount,
                )
                != (
                    record.risk_amount,
                    record.margin_amount,
                    record.notional_amount,
                )
            ):
                raise QualificationLedgerError("event_ledger_request_event_mismatch")
            # A terminal row may have expired years ago; its tombstone is
            # permanent. Only the original creation/transition ordering is
            # constrained, never the current observation vs old deadline.
            chain = by_id[record.reservation_id]
            if len(chain) != record.state_revision:
                raise QualificationLedgerError("event_ledger_transition_incomplete")
            prior = None
            prior_time = created
            for revision, transition in enumerate(chain, start=1):
                stamp = require_aware(transition.occurred_at)
                if (
                    transition.state_revision != revision
                    or transition.from_state != prior
                    or stamp < prior_time
                    or (
                        revision == 1
                        and (transition.to_state != "reserved" or stamp != created)
                    )
                    or (revision > 1 and transition.to_state not in allowed[prior])
                ):
                    raise QualificationLedgerError("event_ledger_transition_invalid")
                journal_witness.append(
                    [
                        record.reservation_id,
                        revision,
                        prior,
                        transition.to_state,
                        stamp.isoformat(),
                    ]
                )
                prior = transition.to_state
                prior_time = stamp
            if prior != record.state or prior_time != updated:
                raise QualificationLedgerError("event_ledger_state_journal_mismatch")
            keys.add(record.original_event_key)
            states[record.state] += 1
            row_witness.append(
                [
                    record.reservation_id,
                    record.original_event_key,
                    record.settlement_currency,
                    record.state,
                    record.state_revision,
                    record.request_sha256,
                    created.isoformat(),
                    updated.isoformat(),
                ]
            )
        received = self._now(selected)
        if received < observed:
            raise QualificationLedgerError("event_ledger_clock_reversed")
        payload = json.dumps(
            {
                "schema_version": "ctcc.consumed_event_journal_inspection.v1",
                "scope_sha256": digest(scope),
                "account_revision": selected.account_revision,
                "ledger_revision": selected.ledger_revision,
                "claims_sha256": selected.claims_sha256,
                "observed_at": observed.isoformat(),
                "received_at": received.isoformat(),
                "event_count": len(keys),
                "transition_count": len(transitions),
                "state_counts": states,
                "event_keys_sha256": _canonical_json_sha256(
                    json.dumps(sorted(keys), separators=(",", ":"))
                ),
                "rows_sha256": _canonical_json_sha256(
                    json.dumps(row_witness, separators=(",", ":"))
                ),
                "transitions_sha256": _canonical_json_sha256(
                    json.dumps(journal_witness, separators=(",", ":"))
                ),
                "db_journal_row_chain_verified": True,
                "db_journal_complete": False,
                "external_event_history_complete": False,
                "source_authenticity_verified": False,
                "execution_authority": False,
                "admission": "DENY",
            },
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("ascii")
        if len(payload) > 4096:
            raise QualificationLedgerError("event_ledger_receipt_bound")
        return _ConsumedEventJournalInspection(
            frozenset(keys), payload, observed, received
        )

    async def _inspect_prospective_event_journal_locked(
        self, session, scope, selected, *, _held0056=None
    ):
        """Private G6-cutover operands; never initialize financial claims.

        This reuses exactly the original retained-row/transition validator.
        The caller owns the native coverage binding, UID/control/coverage locks,
        and subsequent commit/readback. A detached result grants no absence permit.
        """
        scope = checked_bootstrap(scope, LedgerScope)
        if (
            not session.in_transaction()
            or session.get_bind().dialect.name != "postgresql"
            or type(selected) is not QualificationAccountScope
            or (selected.environment, selected.account_id, selected.settlement_currency)
            != (scope.environment, scope.account_id, scope.settlement_currency)
        ):
            raise QualificationLedgerError("event_ledger_locked_scope_required")

        def check_held():
            if _held0056 is not None:
                from app.database.repositories.qualification_native_checkpoint_v2 import (
                    check_held_event_journal_read_0058_v1,
                )

                check_held_event_journal_read_0058_v1(
                    self, session, scope, selected, _held0056
                )

        check_held()
        await _require_event_journal_session(session)
        check_held()
        await session.execute(
            text(
                "LOCK TABLE public.qualification_account_scopes, "
                "public.qualification_reservations, public.qualification_reservation_transitions "
                "IN SHARE MODE NOWAIT"
            )
        )
        if _held0056 is None:
            await _require_event_journal_schema(session)
        else:
            from app.database.repositories.qualification_native_checkpoint_v2 import (
                require_held_event_journal_read_schema_0058_v1,
            )

            await require_held_event_journal_read_schema_0058_v1(
                self, session, scope, selected, _held0056
            )
        # The original bootstrap validator permits only revision0/null claims/
        # no active holds, or validates existing initialized claims unchanged.
        # It publishes no revision and never maps unknown equity/history to0.
        await self._bootstrap_checkpoint(session, scope, selected, _held0056=_held0056)
        check_held()
        observed = self._now(selected)
        result = await self._inspect_event_journal_rows_locked(
            session, scope, selected, observed
        )
        check_held()
        return result

    async def read_capture_checkpoint(self, scope):
        """Read DB-owned revision and holds, with actual bounded receipt times.

        No caller claims, revision increments, reconciliation, hold release or
        execution permission. The account lock covers every query in the read.
        A later checkpoint must match before runtime mapping may use this one.
        """
        scope = checked(scope, LedgerScope)
        async with self.session_factory() as session, session.begin():
            row = await self._locked(session, scope)
            observed = self._now(row)
            # Validate persisted claims as well as their externally visible hash.
            if self._claims(row).scope != scope:
                raise QualificationLedgerError("ledger_claim_scope_mismatch")
            state = checked(await self._state(session, scope, row), LedgerScopeState)
            received = self._now(row)
            if received < observed:
                raise QualificationLedgerError("ledger_clock_regressed")
        return LedgerCaptureCheckpoint(
            state=state,
            observed_at=observed,
            received_at=received,
            state_sha256=digest(state),
        )

    async def _bootstrap_checkpoint(self, session, scope, row, *, _held0056=None):
        if _held0056 is not None:
            from app.database.repositories.qualification_native_checkpoint_v2 import (
                check_held_qualification_checkpoint_0056_v1,
            )

            check_held_qualification_checkpoint_0056_v1(
                self, session, scope, row, _held0056
            )
        observed = self._now(row)
        state = checked_bootstrap(
            await self._state(session, scope, row), LedgerScopeState
        )
        if row.account_revision == 0:
            if (
                row.claims_json is not None
                or row.claims_sha256 is not None
                or state.active
            ):
                raise QualificationLedgerError("ledger_uninitialized_state_invalid")
            if row.ledger_revision != 0:
                from app.database.repositories.native_leverage_configuration_checkpoint_v55 import (
                    require_initial_configuration_checkpoint_v55,
                )

                await require_initial_configuration_checkpoint_v55(
                    self, session, scope, row, _held0056=_held0056
                )
        else:
            from app.database.repositories.qualification_native_checkpoint_v2 import (
                validate_held_positive_checkpoint_0056_v1,
                validate_positive_checkpoint_claims_v2,
            )

            if _held0056 is None:
                await validate_positive_checkpoint_claims_v2(self, session, scope, row)
            else:
                await validate_held_positive_checkpoint_0056_v1(
                    self, session, scope, row, _held0056
                )
        received = self._now(row)
        if received < observed:
            raise QualificationLedgerError("ledger_clock_regressed")
        return LedgerBootstrapCheckpoint(state, observed, received, digest(state))

    async def initialize_capture_scope(self, scope):
        """Ensure only an unknown local scope, then read it in another session.

        The existing DB0017 zero-revision/null-claims state breaks the cold-start
        dependency without fabricating portfolio claims. Existing claims, holds,
        revisions and tombstones are never overwritten. Commit/readback failure
        gives the caller no successful checkpoint and never grants execution.
        """
        scope = checked_bootstrap(scope, LedgerScope)
        async with self.session_factory() as session, session.begin():
            row = await self._locked(session, scope, create=True)
            before = await self._bootstrap_checkpoint(session, scope, row)
        after = await self.read_bootstrap_checkpoint(scope)
        if before.received_at > after.observed_at:
            raise QualificationLedgerError("ledger_clock_regressed")
        if before.state_sha256 != after.state_sha256:
            raise QualificationLedgerError("ledger_bootstrap_revision_changed")
        return after

    async def read_bootstrap_checkpoint(self, scope):
        """Observe unknown or initialized local state under the existing UID lock."""
        scope = checked_bootstrap(scope, LedgerScope)
        async with self.session_factory() as session, session.begin():
            row = await self._locked(session, scope)
            return await self._bootstrap_checkpoint(session, scope, row)

    async def read_portfolio_checkpoint(self, scope):
        """B5: observe every currency and legacy unknown under the UID lock.

        Legacy tables have no UID and their old writers do not share this lock.
        Short SHARE table locks make this individual read consistent; before/
        after hashes detect observed changes, not exchange-wide atomicity or
        future writer exclusion. Missing legacy initialization remains unknown.
        """
        scope = checked_bootstrap(scope, LedgerScope)
        async with self.session_factory() as session, session.begin():
            if session.get_bind().dialect.name != "postgresql":
                raise QualificationLedgerError(
                    "portfolio_checkpoint_postgresql_required"
                )
            selected = await self._locked(session, scope)
            return await self._read_portfolio_checkpoint_locked(
                session, scope, selected
            )

    async def _read_portfolio_checkpoint_locked(
        self, session, scope, selected, *, _held0056=None
    ):
        """The original B5 body in the caller's same UID-locked transaction."""
        from app.database.models.demo_automation import DemoAutomationState
        from app.database.models.okx_demo import (
            OkxDemoAlgoOrderState,
            OkxDemoOrderState,
            OkxDemoPositionState,
            OkxDemoSyncCheckpoint,
        )

        scope = checked_bootstrap(scope, LedgerScope)
        if (
            not session.in_transaction()
            or session.get_bind().dialect.name != "postgresql"
            or type(selected) is not QualificationAccountScope
            or (selected.environment, selected.account_id, selected.settlement_currency)
            != (scope.environment, scope.account_id, scope.settlement_currency)
        ):
            raise QualificationLedgerError("portfolio_checkpoint_locked_scope_required")
        started = self._now(selected)
        rows = (
            await session.scalars(
                select(QualificationAccountScope)
                .where(
                    QualificationAccountScope.environment == scope.environment,
                    QualificationAccountScope.account_id == scope.account_id,
                )
                .order_by(QualificationAccountScope.settlement_currency)
                .limit(129)
                .with_for_update()
            )
        ).all()
        if not rows or len(rows) > 128:
            raise QualificationLedgerError("portfolio_checkpoint_scope_bound")
        states = []
        for row in rows:
            row_scope = LedgerScope(
                environment=row.environment,
                account_id=row.account_id,
                settlement_currency=row.settlement_currency,
            )
            if _held0056 is None:
                point = await self._bootstrap_checkpoint(session, row_scope, row)
            else:
                point = await self._bootstrap_checkpoint(
                    session, row_scope, row, _held0056=_held0056
                )
            states.append(_plain(point.state))
        # Every durable consumed intent remains unresolved until its own
        # reservation explicitly transitions to reconciled_flat. No TTL.
        intents = (
            await session.execute(
                select(
                    QualificationReservation.reservation_id,
                    QualificationReservation.settlement_currency,
                    QualificationReservation.state,
                    QualificationReservationTransition.state_revision,
                    QualificationReservationTransition.reason_code,
                )
                .join(
                    QualificationReservationTransition,
                    QualificationReservationTransition.reservation_id
                    == QualificationReservation.reservation_id,
                )
                .where(
                    QualificationReservation.environment == scope.environment,
                    QualificationReservation.account_id == scope.account_id,
                    QualificationReservation.state != "reconciled_flat",
                    QualificationReservationTransition.to_state == "consumed",
                )
                .order_by(
                    QualificationReservation.reservation_id,
                    QualificationReservationTransition.state_revision,
                )
                .limit(2049)
            )
        ).all()
        if len(intents) > 2048:
            raise QualificationLedgerError("portfolio_checkpoint_intent_bound")
        await session.execute(
            text(
                "LOCK TABLE demo_automation_state, okx_demo_sync_checkpoints, "
                "okx_demo_order_state, okx_demo_position_state, okx_demo_algo_order_state IN SHARE MODE"
            )
        )
        automation_rows = (
            await session.scalars(select(DemoAutomationState).limit(2))
        ).all()
        sync_rows = (
            await session.scalars(select(OkxDemoSyncCheckpoint).limit(2))
        ).all()
        blocked = set()
        legacy = {"automation": None, "sync_checkpoint": None}
        if len(automation_rows) != 1 or automation_rows[0].id != 1:
            blocked.add("legacy_automation_initialization_unknown")
        else:
            row = automation_rows[0]
            legacy["automation"] = {
                name: getattr(row, name)
                for name in (
                    "armed",
                    "emergency_stop",
                    "locked",
                    "lock_reasons",
                    "active_instrument_id",
                    "active_client_order_id",
                    "active_start_equity",
                    "active_started_at",
                    "active_trades",
                    "last_started_at",
                    "last_completed_at",
                    "last_error",
                    "updated_at",
                )
            }
            if (
                type(row.active_trades) not in (dict, list)
                or len(row.active_trades) != 0
                or any(
                    getattr(row, name) is not None
                    for name in (
                        "active_instrument_id",
                        "active_client_order_id",
                        "active_start_equity",
                        "active_started_at",
                    )
                )
            ):
                blocked.add("legacy_tracked_exposure_unattributed")
            if (
                row.armed is not False
                or row.locked is not False
                or type(row.lock_reasons) is not list
                or row.lock_reasons
                or row.last_error not in (None, "")
                or (
                    row.last_started_at is not None
                    and (
                        row.last_completed_at is None
                        or row.last_started_at > row.last_completed_at
                    )
                )
            ):
                blocked.add("legacy_inflight_or_uncertain")
        if len(sync_rows) != 1 or sync_rows[0].id != 1:
            blocked.add("legacy_reconciliation_initialization_unknown")
        else:
            row = sync_rows[0]
            legacy["sync_checkpoint"] = {
                name: getattr(row, name)
                for name in (
                    "status",
                    "order_count",
                    "position_count",
                    "algo_order_count",
                    "last_error",
                    "reconciled_at",
                    "updated_at",
                )
            }
            uid_bound = (
                type(row.details) is dict
                and row.details.get("account_uid_sha256")
                == hashlib.sha256(scope.account_id.encode("ascii")).hexdigest()
            )
            legacy["sync_checkpoint"]["exact_uid_bound"] = uid_bound
            binding_id, binding_shape_valid = _checkpoint_credential_session_binding(
                row.details
            )
            legacy["sync_checkpoint"]["credential_session_binding_id"] = binding_id
            if not uid_bound:
                blocked.add("legacy_reconciliation_uid_unbound")
            if not binding_shape_valid:
                blocked.add("legacy_reconciliation_credential_session_unbound")
            if (
                row.status != "reconciled"
                or row.reconciled_at is None
                or row.last_error not in (None, "")
                or any(
                    type(getattr(row, name)) is not int or getattr(row, name) != 0
                    for name in (
                        "order_count",
                        "position_count",
                        "algo_order_count",
                    )
                )
            ):
                blocked.add("legacy_reconciliation_incomplete_or_exposed")
        for name, model, key, condition in (
            (
                "positions",
                OkxDemoPositionState,
                OkxDemoPositionState.position_key,
                None,
            ),
            (
                "orders",
                OkxDemoOrderState,
                OkxDemoOrderState.order_id,
                OkxDemoOrderState.state.not_in(("filled", "canceled", "mmp_canceled")),
            ),
            (
                "algos",
                OkxDemoAlgoOrderState,
                OkxDemoAlgoOrderState.algo_order_id,
                OkxDemoAlgoOrderState.state.not_in(
                    ("canceled", "order_failed", "effective")
                ),
            ),
        ):
            statement = select(key).select_from(model).order_by(key).limit(2049)
            if condition is not None:
                statement = statement.where(condition)
            identities = (await session.scalars(statement)).all()
            if len(identities) > 2048:
                raise QualificationLedgerError("portfolio_checkpoint_legacy_bound")
            legacy[name] = list(identities)
            if identities:
                blocked.add("legacy_unattributed_active_" + name)
        if any(state["active"] for state in states):
            blocked.add("all_currency_local_holds_unresolved")
        if intents:
            blocked.add("all_currency_local_intents_unresolved")
        payload = json.dumps(
            _portfolio_checkpoint_wire(
                {
                    "schema_version": "ctcc.portfolio_local_checkpoint.v2",
                    "environment": scope.environment,
                    "account_id": scope.account_id,
                    "requested_settlement_currency": scope.settlement_currency,
                    "currency_states": states,
                    "unresolved_intents": [list(item) for item in intents],
                    "legacy": legacy,
                    "blocking_reasons": sorted(blocked),
                    "future_writer_exclusion": False,
                    "execution_authority": False,
                }
            ),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode()
        if len(payload) > 262144:
            raise QualificationLedgerError("portfolio_checkpoint_byte_bound")
        received = self._now(selected)
        if received < started:
            raise QualificationLedgerError("portfolio_checkpoint_clock_reversed")
        return PortfolioLocalCheckpoint(payload, started, received)

    @staticmethod
    def _coverage_caps(request, claims, active, coverage):
        # Scenario inputs use exact operands; the pure portfolio gate compares
        # new risk/margin after upward rounding. The durable sampled coverage
        # must ALSO fit caps; it cannot oversubscribe an epsilon.
        # These fixed ceilings do not authorize the caller's policy or account
        # claims; they only prevent looser policy values from granting room.
        from app.trade_qualification import native_ledger_contracts_v2 as native_wire

        policy = (
            request.risk_policy
            if native_wire.is_native_request(request)
            else request.origin.evidence.pre_evidence.policy.portfolio
        )
        if (
            request.scope.settlement_currency != BUCKET_SETTLEMENT_CURRENCY
            or claims.account.settlement_currency != BUCKET_SETTLEMENT_CURRENCY
        ):
            raise QualificationLedgerError("ledger_bucket_currency_unsupported")
        equity = Fraction(claims.account.equity)
        pending = {
            item.reservation_id: item for item in claims.account.pending_reservations
        }
        for item in active:
            pending.pop(item.reservation_id, None)
        exposures = [*claims.account.positions, *pending.values()]
        risks = [Fraction(item.risk_amount) for item in exposures]
        margins = [Fraction(item.margin) for item in exposures]
        risks += [Fraction(item.coverage.risk_amount) for item in active]
        margins += [Fraction(item.coverage.margin_amount) for item in active]
        risk, margin = Fraction(coverage.risk_amount), Fraction(coverage.margin_amount)
        instrument_margins: dict[str, Fraction] = {}
        for item in exposures:
            instrument_margins[item.instrument_id] = instrument_margins.get(
                item.instrument_id, Fraction(0)
            ) + Fraction(item.margin)
        for item in active:
            instrument_margins[item.instrument_id] = instrument_margins.get(
                item.instrument_id, Fraction(0)
            ) + Fraction(item.coverage.margin_amount)
        instrument_id = request.risk_inputs.instrument.instrument_id
        instrument_margins[instrument_id] = (
            instrument_margins.get(instrument_id, Fraction(0)) + margin
        )
        if (
            risk > equity * min(Fraction(policy.risk_per_trade_pct), MAX_TRADE_RISK_PCT)
            or sum(risks) + risk
            > equity
            * min(Fraction(policy.max_portfolio_risk_pct), MAX_PORTFOLIO_STOP_RISK_PCT)
            or any(
                used > MAX_SINGLE_POSITION_MARGIN_USDT
                for used in instrument_margins.values()
            )
            or sum(margins) + margin
            > equity
            * min(Fraction(policy.max_portfolio_margin_pct), MAX_PORTFOLIO_MARGIN_PCT)
            or margin
            + sum(Fraction(item.margin) for item in pending.values())
            + sum(Fraction(item.coverage.margin_amount) for item in active)
            > Fraction(claims.account.available_margin)
        ):
            raise QualificationLedgerError("ledger_rounded_coverage_exceeds_caps")
        notionals = [
            (
                item.instrument_id,
                item.direction,
                item.correlation_group,
                Fraction(item.notional),
            )
            for item in exposures
        ]
        notionals += [
            (
                item.instrument_id,
                item.direction,
                item.correlation_group,
                Fraction(item.coverage.notional_amount),
            )
            for item in active
        ]
        notional = Fraction(coverage.notional_amount)
        direction = request.origin.candidate.direction
        group = request.risk_inputs.instrument.correlation_group
        if (
            notional > Fraction(policy.max_order_notional)
            or sum(item[3] for item in notionals) + notional
            > Fraction(policy.max_portfolio_notional)
            or sum(item[3] for item in notionals if item[1] == direction) + notional
            > Fraction(policy.max_same_direction_notional)
            or sum(item[3] for item in notionals if item[2] == group) + notional
            > Fraction(policy.max_correlated_notional)
        ):
            raise QualificationLedgerError("ledger_rounded_coverage_exceeds_caps")

    async def reserve(self, request):
        return await self._reserve(request)

    async def reserve_control_bound(self, request, *, control_expectation):
        """Commit a control-bound hold, then independently read its exact event.

        A failed post-commit read is uncertain, not a rollback or retry signal.
        The hold remains durable and its receipt is never execution authority.
        """
        receipt = await self._reserve(
            request, control_expectation=bound.freeze_expectation(control_expectation)
        )
        try:
            # Request cancellation of slow connection acquisition or an overall
            # slow read. SQLAlchemy cleanup is awaited; it has no hard wall bound.
            async with asyncio.timeout(
                _CONTROL_RESERVATION_READBACK_CANCEL_AFTER_SECONDS
            ):
                observed = await self.read_event_observation(
                    receipt.scope,
                    receipt.original_event_key,
                    db_timeout_ms=_CONTROL_RESERVATION_READBACK_DB_TIMEOUT_MS,
                )
            if type(observed) is not LedgerEventObservation:
                raise ValueError("exact_ledger_event_observation_required")
            replayed = LedgerEventObservation.model_validate_json(
                observed.canonical_json, strict=True
            )
            if (
                replayed != observed
                or observed.scope != receipt.scope
                or observed.original_event_key != receipt.original_event_key
                or observed.matched != receipt
                or receipt.state != "reserved"
                or observed.request_started_at < receipt.updated_at
            ):
                raise ValueError("reserved_event_readback_mismatch")
        except Exception:  # noqa: BLE001 -- committed hold must survive unknown readback
            raise QualificationLedgerError(
                "ledger_reservation_commit_readback_unknown"
            ) from None
        return receipt

    async def _control_locked(self, session, scope, expectation, *, request=None):
        state, event_sha = await DemoControlRepository.read_in_transaction(
            session, ControlScope(scope.environment, scope.account_id)
        )
        # Reentrant advisory lock in the SAME transaction; no nested session.
        # The shared order is UID -> control row -> qualification scope row.
        row = await self._locked(session, scope)
        bound.guard_current_control(
            state, event_sha, expectation, scope, now=self._now(row), request=request
        )
        return row, state, event_sha

    def reserve_consume_owned_native_v2(self, owner):
        """MOVE one real native R7 owner through reserve/intent; no order IO."""
        from app.trade_qualification import native_ledger_runtime_v2 as native_runtime

        return native_runtime.begin(self, owner, key=_NATIVE_V2_KEY)

    async def _reserve(
        self, request, *, control_expectation=None, _native_binding=None
    ):
        from app.trade_qualification import native_ledger_contracts_v2 as native_wire
        from app.trade_qualification import native_ledger_runtime_v2 as native_runtime

        request = checked_reservation_request(request)
        is_native = native_wire.is_native_request(request)
        if is_native:
            native_runtime._record(self, _native_binding)
            if control_expectation is None:
                raise QualificationLedgerError("native_ledger_control_required")
        elif _native_binding is not None:
            raise QualificationLedgerError("native_ledger_exact_request_required")
        # Request models are frozen. Serialize and hash once before acquiring
        # the account-scoped database lock; canonical() already validates the
        # exact request contract and its size.
        request_json = canonical(request)
        request_sha256 = _canonical_json_sha256(request_json)
        async with self.session_factory() as session, session.begin():
            if is_native:
                await native_runtime.configure_transaction(
                    self, _native_binding, session
                )
                await native_runtime.require_event_journal_write_v2(
                    self, _native_binding, session, request.scope
                )
            else:
                await _require_event_journal_write_schema(session, request.scope)
            if is_native:
                (
                    row,
                    control_state,
                    control_event,
                ) = await native_runtime.control_locked_v2(
                    self, _native_binding, session, request.scope, request=request
                )
            elif control_expectation is None:
                row = await self._locked(session, request.scope)
            else:
                row, control_state, control_event = await self._control_locked(
                    session, request.scope, control_expectation, request=request
                )
            # The UID lock covers every settlement currency and every state.
            # A reconciled-flat tombstone must also reject a legacy reserve
            # using a new report ID or a different currency for the event.
            if await self._event_rows_locked(
                session, request.scope, request.origin.original_event_key
            ):
                raise QualificationLedgerError(
                    "ledger_uid_event_already_recorded"
                    if control_expectation is not None
                    else "ledger_event_already_recorded"
                )
            await self._require_compatible_currency(session, request.scope)
            self._revision(row.ledger_revision, request.expected_ledger_revision)
            self._revision(row.account_revision, request.expected_account_revision)
            now = self._now(row)
            key = request.origin.original_event_key
            rid = reservation_id(request.scope, key)
            if await session.get(QualificationReservation, rid) is not None:
                raise QualificationLedgerError("ledger_event_already_recorded")
            claims = (
                await native_runtime.require_locked(
                    self,
                    _native_binding,
                    session=session,
                    scope_row=row,
                    control_state=control_state,
                    control_event_sha256=control_event,
                    request=request,
                )
                if is_native
                else self._claims(row)
            )
            active = await self._active(session, request.scope, row)
            self._require_no_uncertain(active)
            await self._require_resolved_submissions(session, active)
            coverage, result = (
                native_runtime.prepare_locked(
                    self,
                    _native_binding,
                    request=request,
                    claims=claims,
                    active=active,
                    observed_at=now,
                )
                if is_native
                else prepare_reservation(request, claims, active, observed_at=now)
            )
            if type(request) in (ReservationRequestV2, ReservationRequestV3):
                # Independent of the R7 replay verdict. A caller can currently
                # publish the account revision via reconcile_scope; no owned
                # source witness is persisted with that revision yet.
                self._require_owned_account_revision(claims)
            self._coverage_caps(request, claims, active, coverage)
            record = QualificationReservation(
                **self._keys(request.scope),
                reservation_id=rid,
                original_event_key=key,
                report_id=result.report_id,
                instrument_id=result.instrument_id,
                direction=result.direction,
                correlation_group=request.risk_inputs.instrument.correlation_group,
                request_json=request_json,
                request_sha256=request_sha256,
                coverage_json=canonical(coverage),
                risk_amount=coverage.risk_amount,
                margin_amount=coverage.margin_amount,
                notional_amount=coverage.notional_amount,
                state="reserved",
                state_revision=1,
                deadline=request.origin.deadline,
                created_at=now,
                updated_at=now,
            )
            row.ledger_revision += 1
            row.updated_at = now
            session.add(record)
            await session.flush()
            receipt = self._receipt(record, row)
            if is_native:
                native_runtime.note_reserve_mutation(self, _native_binding, receipt)
            evidence = (
                None
                if control_expectation is None
                else bound.build_reserved_evidence(
                    request,
                    receipt,
                    control_state,
                    control_event,
                    checked_at=now,
                )
            )
            self._journal(
                session,
                record,
                None,
                "risk_reserved" if evidence is None else bound.RESERVED_REASON,
                now,
                evidence,
            )
            await session.flush()
            if is_native:
                await native_runtime.late_guard(
                    self,
                    _native_binding,
                    session=session,
                    scope_row=row,
                    request=request,
                    claims=claims,
                    control_state=control_state,
                    control_event_sha256=control_event,
                )
            else:
                self._late_guard(row, request, claims)
            if control_expectation is not None:
                bound.guard_current_control(
                    control_state,
                    control_event,
                    control_expectation,
                    request.scope,
                    now=self._now(row),
                    request=request,
                )
            return receipt

    @staticmethod
    def _journal(session, record, previous, reason, now, evidence=None):
        session.add(
            QualificationReservationTransition(
                reservation_id=record.reservation_id,
                state_revision=record.state_revision,
                from_state=previous,
                to_state=record.state,
                reason_code=reason,
                evidence_json=evidence,
                occurred_at=now,
            )
        )

    async def _transition(
        self,
        scope,
        key,
        *,
        expected_revision,
        target,
        claims=None,
        record_intent=False,
        execution_binding: SubmissionExecutionBinding | None = None,
        control_expectation=None,
        _native_binding=None,
    ):
        from app.trade_qualification import native_ledger_contracts_v2 as native_wire
        from app.trade_qualification import native_ledger_runtime_v2 as native_runtime

        scope = checked(scope, LedgerScope)
        if _native_binding is not None:
            native_runtime._record(self, _native_binding)
        async with self.session_factory() as session, session.begin():
            if _native_binding is not None:
                await native_runtime.configure_transaction(
                    self, _native_binding, session
                )
                await native_runtime.require_event_journal_write_v2(
                    self, _native_binding, session, scope
                )
            else:
                await _require_event_journal_write_schema(session, scope)
            if _native_binding is not None:
                (
                    row,
                    control_state,
                    control_event,
                ) = await native_runtime.control_locked_v2(
                    self, _native_binding, session, scope
                )
            elif control_expectation is None:
                row = await self._locked(session, scope)
            else:
                row, control_state, control_event = await self._control_locked(
                    session, scope, control_expectation
                )
            self._revision(row.ledger_revision, expected_revision)
            now = self._now(row)
            record = await session.get(
                QualificationReservation, reservation_id(scope, key)
            )
            if record is None:
                raise QualificationLedgerError("ledger_reservation_missing")
            previous = record.state
            allowed = {
                "consumed": {"reserved"},
                "uncertain": {"reserved", "consumed"},
                "reconciled_flat": {"reserved", "consumed", "uncertain"},
            }
            if previous not in allowed[target]:
                raise QualificationLedgerError("ledger_transition_denied")
            if target == "reconciled_flat" and previous in {"consumed", "uncertain"}:
                # Fresh caller claims, including an empty current inventory, do
                # not prove that a submitted order cannot appear later. Retain
                # the hold and intent until an owned post-submit chronology can
                # establish a separate durable closure witness.
                raise QualificationLedgerError(
                    "ledger_post_submit_closure_witness_missing"
                )
            if claims is not None:
                claims = checked(claims, AccountLedgerClaims)
            request_json = record.request_json
            request = decode_reservation_request(request_json)
            is_native = native_wire.is_native_request(request)
            if is_native:
                native_runtime._record(self, _native_binding)
                if control_expectation is None or target != "consumed":
                    raise QualificationLedgerError(
                        "native_ledger_controlled_consume_required"
                    )
            elif _native_binding is not None:
                raise QualificationLedgerError("native_ledger_exact_request_required")
            if _canonical_json_sha256(request_json) != record.request_sha256:
                raise QualificationLedgerError("ledger_request_digest_mismatch")
            if target == "consumed":
                reserved_entry = await session.scalar(
                    select(QualificationReservationTransition).filter_by(
                        reservation_id=record.reservation_id, state_revision=1
                    )
                )
                is_bound = reserved_entry is not None and (
                    reserved_entry.reason_code == bound.RESERVED_REASON
                    or reserved_entry.evidence_json is not None
                )
                if control_expectation is None and is_bound:
                    raise QualificationLedgerError("bound_control_consume_required")
                if control_expectation is not None:
                    if (
                        not is_bound
                        or reserved_entry.reason_code != bound.RESERVED_REASON
                        or reserved_entry.from_state is not None
                        or reserved_entry.to_state != "reserved"
                        or reserved_entry.occurred_at != record.created_at
                        or not record_intent
                        or execution_binding is None
                    ):
                        raise QualificationLedgerError(
                            "bound_control_reservation_required"
                        )
                    reserved_receipt, reserved_control, reserved_event = (
                        bound.replay_reserved_evidence(
                            reserved_entry.evidence_json, request
                        )
                    )
                    current_receipt = self._receipt(record, row)
                    if (
                        any(
                            getattr(reserved_receipt, name)
                            != getattr(current_receipt, name)
                            for name in ReservationReceipt.model_fields
                            if name != "ledger_revision"
                        )
                        or reserved_receipt.ledger_revision
                        > current_receipt.ledger_revision
                    ):
                        raise QualificationLedgerError(
                            "bound_control_reservation_changed"
                        )
                    bound.guard_current_control(
                        reserved_control,
                        reserved_event,
                        control_expectation,
                        scope,
                        now=now,
                        request=request,
                    )
                    bound.guard_current_control(
                        control_state,
                        control_event,
                        control_expectation,
                        scope,
                        now=now,
                        request=request,
                    )
                await self._require_compatible_currency(session, scope)
                current = (
                    await native_runtime.require_locked(
                        self,
                        _native_binding,
                        session=session,
                        scope_row=row,
                        control_state=control_state,
                        control_event_sha256=control_event,
                        request=request,
                    )
                    if is_native
                    else self._claims(row)
                )
                if type(request) in (ReservationRequestV2, ReservationRequestV3):
                    self._revision(
                        row.account_revision, request.expected_account_revision
                    )
                raw = None if is_native else _plain(request)
                if not is_native:
                    raw["risk_inputs"]["account"] = _plain(current.account)
                    raw["risk_inputs"]["authority"] = _plain(current.authority)
                all_active = await self._active(session, scope, row)
                self._require_no_uncertain(all_active)
                await self._require_resolved_submissions(session, all_active)
                active = tuple(
                    item
                    for item in all_active
                    if item.reservation_id != record.reservation_id
                )
                # A collector already includes this hold? Verify it then remove
                # it only for candidate re-evaluation (not from durable state).
                if is_native:
                    fresh_request = request
                    coverage, _ = native_runtime.prepare_locked(
                        self,
                        _native_binding,
                        request=request,
                        claims=current,
                        active=active,
                        observed_at=now,
                    )
                else:
                    current = self._without_self(current, self._receipt(record, row))
                    raw["risk_inputs"]["account"] = _plain(current.account)
                    fresh_request = type(request).model_validate(raw, strict=True)
                    coverage, _ = prepare_reservation(
                        fresh_request, current, active, observed_at=now
                    )
                stored = decode(record.coverage_json, RiskCoverage)
                if any(
                    getattr(coverage, name) > getattr(stored, name)
                    for name in ("risk_amount", "margin_amount", "notional_amount")
                ):
                    raise QualificationLedgerError(
                        "ledger_reservation_no_longer_covers_risk"
                    )
                self._coverage_caps(fresh_request, current, active, stored)
            if target == "reconciled_flat":
                if claims is None or claims.scope != scope:
                    raise QualificationLedgerError(
                        "ledger_reconciliation_scope_mismatch"
                    )
                validate_claims(
                    claims, now, newer_than=require_aware(record.updated_at)
                )
                account = claims.account
                if account.positions or account.pending_reservations:
                    raise QualificationLedgerError(
                        "ledger_reconciliation_requires_flat_no_pending"
                    )
                policy = request.origin.evidence.pre_evidence.policy.portfolio
                if any(
                    (now - stamp.observed_at).total_seconds() > policy.max_age_seconds
                    for stamp in claim_stamps(claims)
                ):
                    raise QualificationLedgerError("ledger_reconciliation_stale")
                self._set_claims(row, claims, now)
            else:
                row.ledger_revision += 1
                row.updated_at = now
            record.state = target
            record.state_revision += 1
            record.updated_at = now
            receipt = self._receipt(record, row)
            if is_native:
                native_runtime.note_consume_mutation(self, _native_binding, receipt)
                execution_binding = native_runtime.execution_binding(
                    self, _native_binding
                )
            intent = (
                build_submission_intent(
                    request, receipt, execution_binding=execution_binding
                )
                if record_intent
                else None
            )
            if control_expectation is not None:
                protected_request_sha256 = (
                    native_runtime._protected_entry_request_sha256_v1(
                        self, _native_binding
                    )
                    if is_native
                    else None
                )
                arguments = (
                    request,
                    intent,
                    reserved_entry.evidence_json,
                    control_state,
                    control_event,
                )
                if protected_request_sha256 is None:
                    intent = bound.build_control_bound_intent(*arguments)
                else:
                    intent = bound.build_control_bound_normal_protected_entry_intent_v1(
                        *arguments,
                        operator_request_sha256=protected_request_sha256,
                    )
            self._journal(
                session,
                record,
                previous,
                bound.CONSUMED_REASON
                if control_expectation is not None
                else "consumed_with_submit_intent"
                if record_intent
                else target,
                now,
                intent.canonical_json
                if intent is not None
                else canonical(claims)
                if claims is not None
                else None,
            )
            await session.flush()
            if target == "consumed":
                if is_native:
                    await native_runtime.late_guard(
                        self,
                        _native_binding,
                        session=session,
                        scope_row=row,
                        request=fresh_request,
                        claims=current,
                        control_state=control_state,
                        control_event_sha256=control_event,
                    )
                    if (
                        native_runtime._protected_entry_request_sha256_v1(
                            self, _native_binding
                        )
                        != protected_request_sha256
                    ):
                        raise QualificationLedgerError(
                            "native_ledger_protected_entry_binding_changed"
                        )
                else:
                    self._late_guard(row, fresh_request, current)
                if control_expectation is not None:
                    bound.guard_current_control(
                        control_state,
                        control_event,
                        control_expectation,
                        scope,
                        now=self._now(row),
                        request=request,
                    )
            return intent if intent is not None else receipt

    @staticmethod
    def _without_self(claims, receipt):
        ids = [item.reservation_id for item in claims.account.pending_reservations]
        if len(set(ids)) != len(ids):
            raise QualificationLedgerError("duplicate_claimed_reservation")
        pending = []
        for item in claims.account.pending_reservations:
            if item.reservation_id != receipt.reservation_id:
                pending.append(item)
                continue
            expected = (
                receipt.instrument_id,
                receipt.direction,
                receipt.scope.settlement_currency,
                receipt.coverage.notional_amount,
                receipt.coverage.margin_amount,
                receipt.coverage.risk_amount,
                receipt.correlation_group,
            )
            if (
                item.instrument_id,
                item.direction,
                item.settlement_currency,
                item.notional,
                item.margin,
                item.risk_amount,
                item.correlation_group,
            ) != expected:
                raise QualificationLedgerError("local_claimed_reservation_conflict")
        raw = _plain(claims)
        raw["account"]["pending_reservations"] = tuple(_plain(item) for item in pending)
        raw["account"]["pending_reservation_count"] = len(pending)
        return AccountLedgerClaims.model_validate(raw, strict=True)

    async def consume_once(self, scope, event_key, *, expected_revision):
        return await self._transition(
            scope, event_key, expected_revision=expected_revision, target="consumed"
        )

    async def consume_with_submission_intent(
        self,
        scope,
        event_key,
        *,
        expected_revision,
        execution_binding: SubmissionExecutionBinding | None = None,
    ):
        """Consume and record derived intent atomically; then independently read.

        No order API is called. A commit/readback exception has an unknown
        outcome; callers must inspect/reconcile, not consume or submit again.
        The existing consume_once API is retained and cannot manufacture this
        newer record retroactively.

        An explicit replayable binding records a v2 exact FOK body in the same
        transition journal. Absence retains v1; invalid bindings roll back and
        never fall back to v1. Neither version grants submission authority.
        """
        intent = await self._transition(
            scope,
            event_key,
            expected_revision=expected_revision,
            target="consumed",
            record_intent=True,
            execution_binding=execution_binding,
        )
        return await self.read_submission_intent(
            scope, event_key, expected_sha256=intent.sha256
        )

    async def read_submission_intent(self, scope, event_key, *, expected_sha256):
        """Historical committed readback only, never crash-recovery dispatch."""
        return await self._read_submission_intent(
            scope, event_key, expected_sha256=expected_sha256
        )

    async def consume_with_control_bound_submission_intent(
        self,
        scope,
        event_key,
        *,
        expected_revision,
        control_expectation,
        execution_binding,
    ):
        """Atomic controlled consume plus separate-session replay; still DENY.

        Unknown commit/readback outcomes retain the consumed reservation and
        intent. No retry, issuer, source/config mapper or order IO exists here.
        """
        expectation = bound.freeze_expectation(control_expectation)
        intent = await self._transition(
            scope,
            event_key,
            expected_revision=expected_revision,
            target="consumed",
            record_intent=True,
            execution_binding=execution_binding,
            control_expectation=expectation,
        )
        return await self.read_control_bound_submission_intent(
            scope, event_key, expected_sha256=intent.sha256
        )

    async def read_control_bound_submission_intent(
        self, scope, event_key, *, expected_sha256
    ):
        return await self._read_submission_intent(
            scope, event_key, expected_sha256=expected_sha256, control_bound=True
        )

    async def _read_submission_intent(
        self,
        scope,
        event_key,
        *,
        expected_sha256,
        control_bound=False,
        _native_binding=None,
    ):
        from app.trade_qualification import native_ledger_runtime_v2 as native_runtime

        scope = checked(scope, LedgerScope)
        if (
            type(expected_sha256) is not str
            or len(expected_sha256) != 64
            or any(char not in "0123456789abcdef" for char in expected_sha256)
        ):
            raise QualificationLedgerError("submit_intent_integrity_mismatch")
        if _native_binding is not None:
            native_runtime._record(self, _native_binding)
        async with self.session_factory() as session, session.begin():
            if _native_binding is not None:
                await native_runtime.configure_transaction(
                    self, _native_binding, session
                )
            return await self._read_submission_intent_in_transaction(
                session,
                scope,
                event_key,
                expected_sha256=expected_sha256,
                control_bound=control_bound,
                _native_binding=_native_binding,
            )

    async def _read_submission_intent_in_transaction(
        self,
        session,
        scope,
        event_key,
        *,
        expected_sha256,
        control_bound=False,
        _native_binding=None,
    ):
        from app.trade_qualification import native_ledger_runtime_v2 as native_runtime

        scope = checked(scope, LedgerScope)
        if (
            type(expected_sha256) is not str
            or len(expected_sha256) != 64
            or any(char not in "0123456789abcdef" for char in expected_sha256)
        ):
            raise QualificationLedgerError("submit_intent_integrity_mismatch")
        if _native_binding is not None:
            await native_runtime.require_intent_read_session_v2(
                self,
                _native_binding,
                session,
                scope=scope,
                event_key=event_key,
                expected_sha256=expected_sha256,
            )
        if _native_binding is not None:
            await native_runtime.read_control_v2(self, _native_binding, session, scope)
        elif control_bound:
            await DemoControlRepository.read_in_transaction(
                session, ControlScope(scope.environment, scope.account_id)
            )
        scope_row = await self._locked(session, scope)
        if _native_binding is not None:
            native_runtime._actual_session(self, _native_binding, session)
        record = await session.get(
            QualificationReservation, reservation_id(scope, event_key)
        )
        if _native_binding is not None:
            native_runtime._actual_session(self, _native_binding, session)
        if record is None:
            raise QualificationLedgerError("ledger_reservation_missing")
        entries = (
            await session.scalars(
                select(QualificationReservationTransition)
                .filter_by(reservation_id=record.reservation_id, to_state="consumed")
                .limit(2)
            )
        ).all()
        if _native_binding is not None:
            native_runtime._actual_session(self, _native_binding, session)
        if (
            len(entries) != 1
            or entries[0].reason_code
            != (
                bound.CONSUMED_REASON
                if control_bound
                else "consumed_with_submit_intent"
            )
            or entries[0].from_state != "reserved"
            or entries[0].state_revision != 2
            or entries[0].evidence_json is None
        ):
            raise QualificationLedgerError("submit_intent_missing")
        entry = entries[0]
        request_json = record.request_json
        request = decode_reservation_request(request_json)
        if _canonical_json_sha256(request_json) != record.request_sha256:
            raise QualificationLedgerError("ledger_request_digest_mismatch")
        if control_bound:
            intent, consumed = bound.replay_control_bound_intent(
                entry.evidence_json, request, expected_sha256=expected_sha256
            )
            reserved_entry = await session.scalar(
                select(QualificationReservationTransition).filter_by(
                    reservation_id=record.reservation_id, state_revision=1
                )
            )
            if _native_binding is not None:
                native_runtime._actual_session(self, _native_binding, session)
            envelope = bound._document(intent.canonical_json)
            if (
                reserved_entry is None
                or reserved_entry.from_state is not None
                or reserved_entry.to_state != "reserved"
                or reserved_entry.reason_code != bound.RESERVED_REASON
                or reserved_entry.evidence_json != envelope["reservation_binding_json"]
                or reserved_entry.occurred_at != record.created_at
            ):
                raise QualificationLedgerError("bound_control_reserved_journal_invalid")
            _, reserved_control, reserved_event = bound.replay_reserved_evidence(
                reserved_entry.evidence_json, request
            )
            if _native_binding is not None:
                await native_runtime.verify_control_history_v2(
                    self, _native_binding, session, reserved_control, reserved_event
                )
            else:
                await DemoControlRepository.verify_historical_binding(
                    session, reserved_control, reserved_event
                )
        else:
            intent, consumed = replay_submission_intent(
                entry.evidence_json, request, expected_sha256=expected_sha256
            )
        current = self._receipt(record, scope_row)
        if (
            any(
                getattr(consumed, name) != getattr(current, name)
                for name in (
                    "scope",
                    "reservation_id",
                    "original_event_key",
                    "report_id",
                    "instrument_id",
                    "direction",
                    "correlation_group",
                    "request_sha256",
                    "deadline",
                )
            )
            or consumed.created_at != current.created_at
            or consumed.updated_at != require_aware(entry.occurred_at)
            or consumed.coverage != current.coverage
            or consumed.ledger_revision > current.ledger_revision
            or consumed.account_revision > current.account_revision
            or current.state == "reserved"
            or consumed.state_revision > current.state_revision
        ):
            raise QualificationLedgerError("submit_intent_journal_mismatch")
        if _native_binding is not None:
            await native_runtime.require_locked_intent_readback_v2(
                self,
                _native_binding,
                session=session,
                scope_row=scope_row,
                request=request,
                intent=intent,
                current=current,
                consumed=consumed,
            )
        return intent

    async def mark_uncertain(self, scope, event_key, *, expected_revision):
        return await self._transition(
            scope, event_key, expected_revision=expected_revision, target="uncertain"
        )

    @staticmethod
    def _require_no_uncertain(active):
        # A durable unknown result inhibits every event in this exact account
        # scope. It survives restart and only explicit verified reconciliation
        # can retire the existing tombstone; expiry cannot release the hold.
        if any(item.state == "uncertain" for item in active):
            raise QualificationLedgerError("ledger_uncertain_exposure_inhibits_entry")

    async def _require_resolved_submissions(self, session, active):
        from app.database.models.submission_reporting import (
            QualificationReportSpool,
            QualificationSubmissionOutcome,
        )
        from app.database.repositories.submission_reporting import (
            SubmissionReportingRepository,
        )
        from app.trade_evidence.submission_reporting import SubmissionReportingError

        consumed = {item.reservation_id for item in active if item.state == "consumed"}
        if not consumed:
            return
        outcomes = (
            await session.scalars(
                select(QualificationSubmissionOutcome).where(
                    QualificationSubmissionOutcome.reservation_id.in_(consumed),
                    QualificationSubmissionOutcome.observation_kind == "initial",
                )
            )
        ).all()
        observed = {item.reservation_id for item in outcomes}
        # An initial row alone is not a resolved exchange response. Verify its
        # immutable intent/capture/outcome/report chain for the audit, but even
        # an exact acknowledgement or rejection is not a durable fill,
        # protection, or flat-closure witness for a consumed intent.
        if observed != consumed or len(outcomes) != len(consumed):
            raise QualificationLedgerError(
                "ledger_unresolved_submission_inhibits_entry"
            )
        outcome_ids = tuple(item.outcome_id for item in outcomes)
        spools = (
            await session.scalars(
                select(QualificationReportSpool).where(
                    QualificationReportSpool.outcome_id.in_(outcome_ids)
                )
            )
        ).all()
        if len(spools) != len(consumed) or {item.outcome_id for item in spools} != set(
            outcome_ids
        ):
            raise QualificationLedgerError(
                "ledger_unresolved_submission_inhibits_entry"
            )
        reporter = SubmissionReportingRepository(self.session_factory, clock=self.clock)
        try:
            for spool in spools:
                outcome, _, _ = await reporter._verify_spool(session, spool)
                if outcome.reservation_id not in consumed or outcome.status not in {
                    "acknowledged",
                    "rejected",
                }:
                    raise SubmissionReportingError("submission_still_unresolved")
        except (
            SubmissionReportingError,
            QualificationLedgerError,
            ValueError,
            TypeError,
        ):
            raise QualificationLedgerError(
                "ledger_unresolved_submission_inhibits_entry"
            ) from None
        # No positive post-submit closure issuer exists yet. The consumed hold
        # remains active across restart and must inhibit another event until a
        # separate verified reconciliation explicitly retires it.
        raise QualificationLedgerError("ledger_consumed_exposure_unresolved")

    @staticmethod
    async def _require_compatible_currency(session, scope):
        other = await session.scalar(
            select(QualificationReservation.reservation_id)
            .where(
                QualificationReservation.environment == scope.environment,
                QualificationReservation.account_id == scope.account_id,
                QualificationReservation.settlement_currency
                != scope.settlement_currency,
                QualificationReservation.state != "reconciled_flat",
            )
            .limit(1)
        )
        if other is not None:
            # No conversion or cross-currency portfolio-cap claim is made.
            # Unknown/consumed/reserved exposure in another currency all deny.
            raise QualificationLedgerError("ledger_cross_currency_exposure_unknown")

    async def record_submission_observation(self, scope, event_key, **kwargs):
        """DB0018 observation/spool transaction; never sends an exchange order."""
        from app.database.repositories.submission_reporting import (
            SubmissionReportingRepository,
        )

        return await SubmissionReportingRepository(
            self.session_factory, clock=self.clock
        ).record_observation(scope, event_key, **kwargs)

    async def reconcile_reservation(
        self, scope, event_key, *, claims, expected_revision
    ):
        return await self._transition(
            scope,
            event_key,
            expected_revision=expected_revision,
            target="reconciled_flat",
            claims=claims,
        )
