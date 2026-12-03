"""Fresh stopped Demo ledger and restricted-writer mirror observation."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType
from typing import Literal

from sqlalchemy import text

from app.core import native_locked_demo_control_0056_v1 as locked
from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import native_database_profile_v1 as profiles
from app.domain import native_retained_report_schema_v64 as retained64
from app.domain import native_stopped_legacy_exposure_0063_v1 as legacy63
from app.domain.source_primitives import canonical, sha
from app.trade_qualification import demo_control as control
from app.trade_qualification.reservations import LedgerScope

_SCOPES = text("""
SELECT settlement_currency, account_revision, ledger_revision, claims_sha256
FROM public.qualification_account_scopes
WHERE environment='demo' AND account_id=:uid
ORDER BY settlement_currency LIMIT 129 FOR UPDATE
""")
_SNAPSHOT_SQL = """
WITH shared AS MATERIALIZED (
 SELECT s.id, s.control_revision, s.armed, s.emergency_stop, s.locked,
        s.restart_latch_required, s.lock_reasons, s.active_trades,
        s.active_instrument_id IS NULL AND s.active_client_order_id IS NULL
          AND s.active_start_equity IS NULL AND s.active_started_at IS NULL
          AND s.last_error IS NULL AS no_active_operation,
        s.updated_at, s.last_started_at, s.last_completed_at,
        pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
          pg_catalog.to_jsonb(s)::text,'UTF8')), 'hex') AS sha256
 FROM public.demo_automation_state AS s ORDER BY s.id LIMIT 2
), mirror AS MATERIALIZED (
 SELECT m.id, m.status, m.order_count, m.position_count, m.algo_order_count,
        m.last_error IS NULL AS no_error,
        m.details->>'account_uid_sha256' AS uid_sha256,
        m.reconciled_at, m.updated_at,
        pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(
          pg_catalog.to_jsonb(m)::text,'UTF8')), 'hex') AS sha256
 FROM public.okx_demo_sync_checkpoints AS m ORDER BY m.id LIMIT 2
)
SELECT pg_catalog.clock_timestamp() AS observed_at,
       (SELECT jsonb_agg(to_jsonb(shared)) FROM shared) AS shared,
       (SELECT jsonb_agg(to_jsonb(mirror)) FROM mirror) AS mirror,
       NOT EXISTS (SELECT FROM public.demo_control_journal
                   WHERE environment='demo' AND account_id=:uid
                     AND control_revision>:control_revision) AS current_stop,
       (SELECT count(*) FROM (SELECT FROM public.qualification_reservations
          WHERE state IS DISTINCT FROM 'reconciled_flat' LIMIT 1) AS pending) AS active_reservations,
       (SELECT count(*) FROM (SELECT FROM public.qualification_leverage_configuration_intents_v1
          WHERE phase NOT IN ('settled','no_change','not_sent') OR phase IS NULL
          LIMIT 1) AS pending) AS active_configurations,
       (SELECT count(*) FROM (SELECT FROM public.okx_demo_position_state
          LIMIT 1) AS pending) AS mirror_positions,
       (SELECT count(*) FROM (SELECT FROM public.okx_demo_order_state
          WHERE state NOT IN ('filled','canceled','mmp_canceled') OR state IS NULL
          LIMIT 1) AS pending) AS mirror_orders,
       (SELECT count(*) FROM (SELECT FROM public.okx_demo_algo_order_state
          WHERE state NOT IN ('canceled','order_failed','effective') OR state IS NULL
          LIMIT 1) AS pending) AS mirror_algos,
       (SELECT count(*) FROM (SELECT FROM public.demo_soak_sessions
          WHERE state='running' LIMIT 1) AS pending) AS running_soak
"""
_SNAPSHOT = text(_SNAPSHOT_SQL)
_SNAPSHOT_0063 = text(_SNAPSHOT_SQL + f", {legacy63.SIGNATURE} AS legacy_exposure\n")
_SNAPSHOT_0064 = text(
    _SNAPSHOT_SQL + f", {retained64.LEGACY_SIGNATURE} AS legacy_exposure\n"
)
_SNAPSHOTS = MappingProxyType({"0062": _SNAPSHOT, "0063": _SNAPSHOT_0063})
_INVENTORY = (
    "active_configurations",
    "active_reservations",
    "mirror_algos",
    "mirror_orders",
    "mirror_positions",
    "running_soak",
)
_OWNER_ONLY = legacy63.TABLES


class StoppedDemoLocalObservation0062Refused(ValueError):
    """The registered stopped identity or fresh local snapshot could not be proven."""


@dataclass(frozen=True, slots=True, repr=False)
class StoppedDemoLocalObservation0062V1:
    account_binding_sha256: str
    control_revision: int
    control_event_sha256: str
    shared_control_revision: int
    shared_state_sha256: str
    scope_revisions: tuple[tuple[str, int, int, str | None], ...]
    mirror_checkpoint_sha256: str | None
    inventory: tuple[tuple[str, int], ...]
    observed_at: datetime = field(compare=False)
    database_head: Literal["0062", "0063", "0064"] = "0062"
    legacy_exposure: tuple[tuple[str, bool], ...] | None = None
    owner_only_tables: tuple[str, ...] = field(default=_OWNER_ONLY, init=False)

    @property
    def owner_only_verified(self) -> bool:
        return (
            self.database_head in ("0063", "0064") and self.legacy_exposure is not None
        )


def _need(value):
    if value is not True:
        raise StoppedDemoLocalObservation0062Refused(
            "native_stopped_demo_local_0062_refused"
        ) from None


def _timestamp(value):
    stamp = datetime.fromisoformat(value) if type(value) is str else value
    _need(type(stamp) is datetime and stamp.tzinfo is UTC)
    return stamp


def _scope_revisions(scopes, scope):
    _need(1 <= len(scopes) <= 128)
    checked = []
    for currency, account_revision, ledger_revision, claims_sha256 in scopes:
        LedgerScope(
            environment=scope.environment,
            account_id=scope.account_id,
            settlement_currency=currency,
        )
        _need(
            type(account_revision) is type(ledger_revision) is int
            and 0 <= account_revision <= ledger_revision
        )
        _need(
            claims_sha256 is None
            if account_revision == 0
            else control.sha(claims_sha256) == claims_sha256
        )
        checked.append((currency, account_revision, ledger_revision, claims_sha256))
    currencies = [row[0] for row in checked]
    _need(
        len(set(currencies)) == len(currencies)
        and scope.settlement_currency in currencies
    )
    return tuple(sorted(checked))


def _shared_stop(rows, now):
    _need(type(rows) is list and len(rows) == 1 and type(rows[0]) is dict)
    row = rows[0]
    reasons = row["lock_reasons"]
    _need(
        type(row["id"]) is int
        and row["id"] == 1
        and type(row["control_revision"]) is int
        and row["control_revision"] > 0
        and row["armed"] is False
        and row["emergency_stop"]
        is row["locked"]
        is row["restart_latch_required"]
        is True
        and type(reasons) is list
        and all(type(reason) is str and reason for reason in reasons)
        and "emergency_stop_engaged" in reasons
        and type(row["active_trades"]) is dict
        and not row["active_trades"]
        and row["no_active_operation"] is True
        and _timestamp(row["updated_at"]) <= now
    )
    first, last = row["last_started_at"], row["last_completed_at"]
    _need(
        (first is last is None)
        or (
            first is not None
            and last is not None
            and _timestamp(first) <= _timestamp(last) <= now
        )
    )
    return row["control_revision"], control.sha(row["sha256"])


def _mirror_checkpoint(rows, now, uid):
    if rows is None:
        # SQL aggregate over a genuinely empty singleton table. The mirror's
        # provenance stays unknown even though its current tables were checked.
        return None
    _need(type(rows) is list and len(rows) == 1 and type(rows[0]) is dict)
    row = rows[0]
    _need(
        type(row["id"]) is int
        and row["id"] == 1
        and row["status"] == "reconciled"
        and row["no_error"] is True
        and row["uid_sha256"] == sha(uid.encode("ascii"))
        and all(
            type(row[name]) is int and row[name] == 0
            for name in ("order_count", "position_count", "algo_order_count")
        )
        and _timestamp(row["reconciled_at"]) <= _timestamp(row["updated_at"]) <= now
    )
    return control.sha(row["sha256"])


def _legacy_exposure(raw, database_head):
    if database_head == "0062":
        _need("legacy_exposure" not in raw)
        return None
    value = raw.get("legacy_exposure")
    _need(
        database_head in ("0063", "0064")
        and type(value) is dict
        and set(value) == set(_OWNER_ONLY)
        and all(present is False for present in value.values())
    )
    return tuple((table, value[table]) for table in _OWNER_ONLY)


def _observation(scopes, raw, proof, scope, *, database_head="0062"):
    observed_at = _timestamp(raw["observed_at"])
    stopped = proof.control
    state = control.checked(stopped.state, control.ControlState)
    _need(
        database_head in ("0062", "0063", "0064")
        and proof.database_head == database_head
        and proof.issuance_authority is proof.execution_authority is False
        and state.scope == control.ControlScope(scope.environment, scope.account_id)
        and state.emergency_stop is True
        and state.arm_request_id is state.arm_expires_at is None
        and state.lease_until <= observed_at
        and _timestamp(stopped.observed_at) <= observed_at
        and raw["current_stop"] is True
    )
    inventory = tuple((name, raw[name]) for name in _INVENTORY)
    # SQL counts at most one qualifying row per category. A returned zero
    # proves absence in that table snapshot; a positive count is a refusal.
    _need(all(type(count) is int and count == 0 for _, count in inventory))
    shared_revision, shared_sha256 = _shared_stop(raw["shared"], observed_at)
    return StoppedDemoLocalObservation0062V1(
        account_binding_sha256=sha(
            canonical((scope.environment, scope.account_id, scope.settlement_currency))
        ),
        control_revision=state.revision,
        control_event_sha256=control.sha(stopped.event_sha256),
        shared_control_revision=shared_revision,
        shared_state_sha256=shared_sha256,
        scope_revisions=_scope_revisions(scopes, scope),
        mirror_checkpoint_sha256=_mirror_checkpoint(
            raw["mirror"], observed_at, scope.account_id
        ),
        inventory=inventory,
        observed_at=observed_at,
        database_head=database_head,
        legacy_exposure=_legacy_exposure(raw, database_head),
    )


async def observe_stopped_demo_local_0062_v1(
    selection,
) -> StoppedDemoLocalObservation0062V1:
    """Sample current restricted-role DATA under exact held UID and Control locks."""
    try:
        selected = selectors._record(selection)
        _need(selected["purpose_0056"] is selectors._RUNTIME_RESTART_OBSERVE_0062)
        profile = selectors._selection_database_profile_0056(selection)
        database_head = profiles.head(profile)
        snapshot_sql = _SNAPSHOTS.get(database_head)
        _need(snapshot_sql is not None)
        factories = selected["factories"]
        roles = selected["source_roles_0056"]
        evidence = selected["evidence"]
        plan = evidence.current_plan
        _need(
            plan.environment == "demo"
            and plan.settlement_currency == "USDT"
            and plan.expected_uid == evidence.scope_config.expected_uid
            and plan.expected_main_uid == evidence.scope_config.expected_main_uid
        )
        scope = LedgerScope(
            environment=plan.environment,
            account_id=plan.expected_uid,
            settlement_currency=plan.settlement_currency,
        )
        args = {"uid": scope.account_id}
        purpose = locked.NativeWriterControlPurpose0056.PREPARE_OBSERVATION
        async with (
            factories.writer_factory() as session,
            session.begin() as transaction,
        ):
            async with locked.held_native_writer_control_0056_v1(
                factories,
                session,
                control.ControlScope(scope.environment, scope.account_id),
                roles=roles,
                purpose=purpose,
                profile=profile,
            ) as held:
                _need(
                    held.purpose is purpose
                    and held.startup_admission is held.execution_authority is False
                    and held.observation.database_head == database_head
                    and all(
                        session.get_bind(clause=sql) is session.bind.sync_engine
                        for sql in (_SCOPES, snapshot_sql)
                    )
                )
                scopes = (await session.execute(_SCOPES, args)).all()
                held.check_held()
                control_revision = held.observation.control.state.revision
                snapshot = await session.execute(
                    snapshot_sql, {**args, "control_revision": control_revision}
                )
                held.check_held()
                result = _observation(
                    scopes,
                    snapshot.mappings().one(),
                    held.observation,
                    scope,
                    database_head=database_head,
                )
            await transaction.rollback()
        _need(selectors._record(selection) is selected)
        return result
    except StoppedDemoLocalObservation0062Refused:
        raise
    except Exception:  # noqa: BLE001 -- no private SQL, route or account details escape.
        raise StoppedDemoLocalObservation0062Refused(
            "native_stopped_demo_local_0062_refused"
        ) from None
