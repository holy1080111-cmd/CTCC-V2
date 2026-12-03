"""Native DB0056 observation contract; neither a provisioner nor API preflight."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from sqlalchemy import text

from app.core import native_role_preflight_v1 as current55
from app.database.repositories import (
    collector_current_0055_multirole_catalog_v1 as native_factories,
)
from app.database.repositories import (
    collector_current_0056_multirole_catalog_v1 as multirole,
)
from app.database.repositories import public_runtime_bundle_custody as custody
from app.demo_automation import native_server_selectors_v2 as selectors
from app.domain import account_history_original_frame_v1 as frame_policy
from app.domain import account_history_partition_catalog_v1 as partition_policy
from app.domain import collector_current_0056_inherited_catalog_v1 as inherited
from app.domain import native_database_profile_v1 as profiles
from app.domain.source_primitives import canonical, sha
from scripts import current0056_fitted_delta_catalog_v1 as fitted

EXPECTED_0056_NATIVE_REFERENCE_SHA256 = ""
_HEAD = text("""
SELECT version_num::text,
       EXISTS (
           SELECT 1 FROM pg_catalog.pg_stat_ssl
           WHERE pid = pg_catalog.pg_backend_pid() AND ssl
       )
FROM public.alembic_version
""")
_FITTED_FUNCTION_NAMES = frozenset(
    signature.partition("(")[0] for signature in fitted.INTERNAL | fitted.APIS.keys()
)
_FITTED_DEMO_ACCESS = text("""
SELECT r.rolname::text, p.proname::text,
       pg_catalog.has_function_privilege(r.oid, p.oid, 'EXECUTE')
FROM pg_catalog.pg_roles r
CROSS JOIN pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
WHERE r.rolname::text = ANY(CAST(:roles AS text[]))
  AND n.nspname = 'public'
  AND pg_catalog.starts_with(p.proname::text, 'gate3_fitted_')
""")
_OWNER_SETTINGS = (
    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ",
    "SET TRANSACTION READ ONLY",
    "SET LOCAL search_path TO pg_catalog, pg_temp",
    "SET LOCAL TIME ZONE 'UTC'",
    "SET LOCAL synchronous_commit = 'on'",
    "SET LOCAL lock_timeout='1000ms'",
    "SET LOCAL statement_timeout='10000ms'",
)


class NativeRoles0056ObservationError(ValueError):
    """Fixed refusal without a route, role name, or catalog document."""


@dataclass(frozen=True, slots=True)
class NativeRoles0056ObservationV1:
    inherited_native_definitions_sha256: str
    frame_writer_observation_sha256: str
    raw_custody_catalog_sha256: str
    fitted_owner_catalog_sha256: str
    granted_inherited_acl_shape_sha256: str
    schema: Literal["ctcc.native_only.actual0056_role_observation.v1"] = field(
        default="ctcc.native_only.actual0056_role_observation.v1", init=False
    )
    database_head: Literal["0056"] = field(default="0056", init=False)
    native_reference_sealed: Literal[False] = field(default=False, init=False)
    native_baseline_admission: Literal[False] = field(default=False, init=False)
    startup_admission: Literal[False] = field(default=False, init=False)
    account_complete: Literal[False] = field(default=False, init=False)
    execution_authority: Literal[False] = field(default=False, init=False)
    admission: Literal["DENY"] = field(default="DENY", init=False)


@dataclass(frozen=True, slots=True)
class RestrictedNativeRoles0056ObservationV1:
    """Owner-free role observation; deliberately cannot authorize startup."""

    inherited_native_definitions_sha256: str
    frame_writer_observation_sha256: str
    raw_custody_catalog_sha256: str
    granted_inherited_acl_shape_sha256: str
    schema: str = field(default="ctcc.native_only.restricted0056_role_observation.v1")
    database_head: Literal[
        "0056", "0057", "0058", "0059", "0060", "0061", "0062", "0063", "0064"
    ] = field(default="0056")
    native_reference_sealed: Literal[False] = field(default=False, init=False)
    native_baseline_admission: Literal[False] = field(default=False, init=False)
    startup_admission: Literal[False] = field(default=False, init=False)
    account_complete: Literal[False] = field(default=False, init=False)
    execution_authority: Literal[False] = field(default=False, init=False)
    admission: Literal["DENY"] = field(default="DENY", init=False)


def _need(condition: bool) -> None:
    if condition is not True:
        raise NativeRoles0056ObservationError(
            "native_roles_0056_observation_unavailable"
        )


def _is_digest(value) -> bool:
    return (
        type(value) is str
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _granted_inherited_acl_shape_sha256(
    names, native_definitions_sha256, *, profile=profiles.DB0056
):
    profiles.checked(profile)
    """Role-neutral shape of the *checked* inherited postgrant ACL phase.

    Call only after the actual effective ACL and fitted exclusion probes in
    the same writer transaction. This describes their exact checked scope; it
    is not a digest of a raw catalog, an independent reference, or admission.
    """
    _need(
        type(names) is tuple
        and len(names) == 3
        and len(set(names)) == 3
        and _is_digest(native_definitions_sha256)
    )
    core, account = current55.account_acl._plans(*names)
    previous, lifecycle = current55.lifecycle_acl._plans(*names)
    _need(
        len(core) == 28
        and len(account) == 11
        and len(lifecycle) == 3
        and previous == core + account
    )
    labels = dict(zip(names, ("writer", "custody", "frame_reader"), strict=True))
    plan = profiles.grant_plan(profile, names)
    _need(all(item.login in labels for item in plan))
    return sha(
        canonical(
            {
                "schema": profiles.schema(
                    profile, "ctcc.native_only.db0056.granted_inherited_acl_shape.v1"
                ),
                "database_head": profiles.head(profile),
                "phase": "postgrant_checked_effective_acl",
                "inherited_native_definitions_sha256": native_definitions_sha256,
                "grant_count": len(plan),
                "grant_plan": [
                    [item.kind, item.target, list(item.rights), labels[item.login]]
                    for item in plan
                ],
                "fitted_demo_execute": False,
            }
        )
    )


async def _catalog(session, sql):
    return (await session.execute(text(sql))).scalar_one()


async def _identity_at_0056(session, name, *, profile=profiles.DB0056):
    profiles.checked(profile)
    observed = await current55._identity(session, name)
    rows = (await session.execute(_HEAD)).all()
    _need(
        len(rows) == 1 and rows[0][0] == profiles.head(profile) and rows[0][1] is True
    )
    return observed


async def _restricted_identity(session, name, *, frame, profile=profiles.DB0056):
    await current55._session_settings(session, frame=frame)
    return await _identity_at_0056(session, name, **profiles.arguments(profile))


async def _require_no_effective_demo_fitted_execute(session, names) -> None:
    rows = (await session.execute(_FITTED_DEMO_ACCESS, {"roles": list(names)})).all()
    expected = {(name, routine) for name in names for routine in _FITTED_FUNCTION_NAMES}
    _need(
        len(rows) == len(expected)
        and all(type(row[2]) is bool and row[2] is False for row in rows)
        and {(row[0], row[1]) for row in rows} == expected
    )


async def _owner_fitted_catalog(owner_factory, owner_name, demo_names):
    async with owner_factory() as session, session.begin():
        for statement in _OWNER_SETTINGS:
            await session.execute(text(statement))
        identity = await _identity_at_0056(session, owner_name)
        first = await _catalog(session, fitted.CATALOG_SQL)
        repeated = await _catalog(session, fitted.CATALOG_SQL)
        _need(canonical(first) == canonical(repeated))
        fingerprint = fitted.inspect_catalog_document(
            first, owner=owner_name, demo_roles=demo_names, fitted_roles=None
        )
        _need(_is_digest(fingerprint))
        _need(await _identity_at_0056(session, owner_name) == identity)
    return identity, fingerprint


async def _restricted_frame_writer(writer, frame, names, *, profile=profiles.DB0056):
    profiles.checked(profile)
    async with (
        writer() as writer_session,
        writer_session.begin(),
        frame() as frame_session,
        frame_session.begin(),
    ):
        writer_identity = await _restricted_identity(
            writer_session, names[0], frame=False, **profiles.arguments(profile)
        )
        # Preserve the historical frame policy's physical transaction setting.
        # This observer executes only SET and SELECT in the frame transaction.
        frame_identity = await _restricted_identity(
            frame_session, names[2], frame=True, **profiles.arguments(profile)
        )
        owner_oid = (
            await writer_session.execute(current55._OWNER_OID_SQL)
        ).scalar_one()
        _need(type(owner_oid) is int and owner_oid > 0)
        await profiles.require_exact_acl(
            await writer_session.connection(),
            names[:3],
            writer_identity[3],
            **profiles.arguments(profile),
        )
        # The inherited ACL reader checks direct routine grants. Effective
        # EXECUTE here also catches PUBLIC on the new fitted routines.
        await _require_no_effective_demo_fitted_execute(writer_session, names[:3])

        partition = await _catalog(frame_session, partition_policy.CATALOG_SQL)
        partition_policy.verify_account_history_partition_catalog(partition)
        _need(partition["tables"][0]["owner_oid"] == owner_oid)
        original = await _catalog(frame_session, frame_policy.CATALOG_SQL)
        frame_policy.verify_catalog(
            original, partition, approved_collector_role_oid=frame_identity[3]
        )
        writer_graph = await _catalog(
            writer_session, inherited.actor_catalog_sql(profile)
        )
        frame_graph = await _catalog(
            frame_session, inherited.actor_catalog_sql(profile)
        )
        pair = multirole.verify_0056_pair(
            frame_graph,
            writer_graph,
            raw_name=names[2],
            writer_name=names[0],
            approved_raw_role_oid=frame_identity[3],
            approved_writer_role_oid=writer_identity[3],
            parent_owner_oid=owner_oid,
            **profiles.arguments(profile),
        )
        _need(
            pair["schema"]
            == profiles.schema(
                profile, "ctcc.collector_current0056.observed_multirole_catalog.v1"
            )
            and pair["database_head"] == profiles.head(profile)
            and pair["actual_separate_roles_observed"] is True
            and pair["native_baseline_admission"] is False
            and pair["account_complete"] is False
            and pair["execution_authority"] is False
            and _is_digest(pair["native_definitions_sha256"])
        )
        acl_phase_sha = _granted_inherited_acl_shape_sha256(
            names[:3], pair["native_definitions_sha256"], **profiles.arguments(profile)
        )
        pair_sha = sha(
            canonical(
                {
                    "partition": partition,
                    "original_frame": original,
                    "current" + profiles.head(profile): {
                        "profile": pair,
                        "raw": frame_graph,
                        "writer": writer_graph,
                    },
                }
            )
        )
    return writer_identity, frame_identity, owner_oid, pair, pair_sha, acl_phase_sha


async def _recheck_granted_writer(
    writer, names, native_sha, acl_phase_sha, *, profile=profiles.DB0056
):
    """Re-read the granted ACL and inherited definitions in a fresh writer session."""
    async with writer() as session, session.begin():
        identity = await _restricted_identity(
            session, names[0], frame=False, **profiles.arguments(profile)
        )
        await profiles.require_exact_acl(
            await session.connection(),
            names[:3],
            identity[3],
            **profiles.arguments(profile),
        )
        await _require_no_effective_demo_fitted_execute(session, names[:3])
        graph = await _catalog(session, inherited.actor_catalog_sql(profile))
        observed = inherited.observe_writer_0056(graph, **profiles.arguments(profile))
        _need(
            observed["database_head"] == profiles.head(profile)
            and observed["native_definitions_sha256"] == native_sha
            and observed["native_baseline_admission"] is False
            and observed["execution_authority"] is False
            and await _identity_at_0056(
                session, names[0], **profiles.arguments(profile)
            )
            == identity
            and _granted_inherited_acl_shape_sha256(
                names[:3], native_sha, **profiles.arguments(profile)
            )
            == acl_phase_sha
        )
    return identity


async def observe_restricted_native_roles_0056_v1(
    selected, *, source: Path, profile=profiles.DB0056
) -> RestrictedNativeRoles0056ObservationV1:
    """Observe the exact three restricted roles without an owner connection.

    This checks a pre-provisioned DB0056 graph. Its result is intentionally
    inert until an independently sealed reference and a separate startup
    contract exist. It never installs grants or opens an owner session.
    """
    try:
        profiles.checked(profile)
        _need(type(selected) is selectors.ConfiguredNativeDemoFactoriesV2)
        _need(isinstance(source, Path))
        writer = selected.writer_factory
        carrier = selected.custody_factory
        frame = selected.frame_reader_factory
        factories = (writer, carrier, frame)
        routes = tuple(
            native_factories._factory_route(factory) for factory in factories
        )
        names = tuple(route[3] for route in routes)
        url_routes = tuple(
            selectors._database_route(factory.kw["bind"].url) for factory in factories
        )
        _need(
            len(set(names)) == 3
            and len(set(url_routes)) == 1
            and all(route[2] == routes[0][2] for route in routes[1:])
            and carrier.kw["bind"] is selected.custody_engine
            and frame.kw["bind"] is selected.frame_reader_engine
        )
        profiles.require_migration(profile, source)
        raw_custody = custody.RuntimeBundleCustodyRepository(carrier)
        async with asyncio.timeout(55):
            (
                writer_identity,
                frame_identity,
                owner_oid,
                pair,
                pair_sha,
                acl_phase_sha,
            ) = await _restricted_frame_writer(
                writer, frame, names, **profiles.arguments(profile)
            )
            async with carrier() as session, session.begin():
                await session.execute(
                    text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                )
                await session.execute(text("SET TRANSACTION READ ONLY"))
                for statement in current55._SETTINGS:
                    await session.execute(text(statement))
                await session.execute(text("SET LOCAL synchronous_commit = 'on'"))
                custody_identity = await _identity_at_0056(
                    session, names[1], **profiles.arguments(profile)
                )
                custody_sha = await raw_custody._catalog(
                    session,
                    **(
                        {"report_only_0060": True}
                        if profile is profiles.DB0060
                        else {"configuration_recovery_0061": True}
                        if profile is profiles.DB0061
                        else {"post_configuration_0062": True}
                        if profile is profiles.DB0062
                        else {"post_configuration_0063": True}
                        if profile is profiles.DB0063
                        else {"post_retained_report_0064": True}
                        if profile is profiles.DB0064
                        else {}
                    ),
                )
                _need(_is_digest(custody_sha))
            writer_after = await _recheck_granted_writer(
                writer,
                names,
                pair["native_definitions_sha256"],
                acl_phase_sha,
                **profiles.arguments(profile),
            )
            current55._same_server(
                writer_identity, custody_identity, frame_identity, writer_after
            )
            _need(
                owner_oid
                not in (writer_identity[3], custody_identity[3], frame_identity[3])
                and tuple(
                    native_factories._factory_route(factory) for factory in factories
                )
                == routes
            )
        return RestrictedNativeRoles0056ObservationV1(
            pair["native_definitions_sha256"],
            pair_sha,
            custody_sha,
            acl_phase_sha,
            schema=profiles.schema(
                profile, "ctcc.native_only.restricted0056_role_observation.v1"
            ),
            database_head=profiles.head(profile),
        )
    except asyncio.CancelledError:
        raise
    except Exception:  # noqa: BLE001 - never reveal DSN, SQL, role or catalog
        raise NativeRoles0056ObservationError(
            "native_roles_0056_observation_unavailable"
        ) from None


async def observe_native_roles_0056_v1(
    selected, *, owner_factory, source: Path
) -> NativeRoles0056ObservationV1:
    """Inspect an owner-run, pre-provisioned Demo-only native DB0056 profile."""
    try:
        _need(type(selected) is selectors.ConfiguredNativeDemoFactoriesV2)
        writer = selected.writer_factory
        carrier = selected.custody_factory
        frame = selected.frame_reader_factory
        factories = (writer, carrier, frame, owner_factory)
        routes = tuple(
            native_factories._factory_route(factory) for factory in factories
        )
        names = tuple(route[3] for route in routes)
        url_routes = tuple(
            selectors._database_route(factory.kw["bind"].url) for factory in factories
        )
        _need(
            len(set(names)) == 4
            and len(set(url_routes)) == 1
            and all(route[2] == routes[0][2] for route in routes[1:3])
            and carrier.kw["bind"] is selected.custody_engine
            and frame.kw["bind"] is selected.frame_reader_engine
        )
        fitted.pinned_migration(source)
        raw_custody = custody.RuntimeBundleCustodyRepository(carrier)
        async with asyncio.timeout(55):
            owner = await _owner_fitted_catalog(owner_factory, names[3], names[:3])
            (
                writer_identity,
                frame_identity,
                owner_oid,
                pair,
                pair_sha,
                acl_phase_sha,
            ) = await _restricted_frame_writer(writer, frame, names)
            async with carrier() as session, session.begin():
                # One snapshot binds the observed 0056 head to all custody
                # queries, whose historical repository supports other heads.
                await session.execute(
                    text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                )
                await session.execute(text("SET TRANSACTION READ ONLY"))
                for statement in current55._SETTINGS:
                    await session.execute(text(statement))
                await session.execute(text("SET LOCAL synchronous_commit = 'on'"))
                custody_identity = await _identity_at_0056(session, names[1])
                custody_sha = await raw_custody._catalog(session)
                _need(_is_digest(custody_sha))
            writer_after = await _recheck_granted_writer(
                writer, names, pair["native_definitions_sha256"], acl_phase_sha
            )
            owner_after = await _owner_fitted_catalog(
                owner_factory, names[3], names[:3]
            )
            current55._same_server(
                writer_identity, custody_identity, frame_identity, writer_after
            )
            _need(
                owner == owner_after
                and owner[0][3] == owner_oid
                and owner[0][4:] == writer_identity[4:]
                and owner_oid
                not in (writer_identity[3], custody_identity[3], frame_identity[3])
                and tuple(
                    native_factories._factory_route(factory) for factory in factories
                )
                == routes
            )
        return NativeRoles0056ObservationV1(
            pair["native_definitions_sha256"],
            pair_sha,
            custody_sha,
            owner[1],
            acl_phase_sha,
        )
    except asyncio.CancelledError:
        raise
    except NativeRoles0056ObservationError:
        raise
    except Exception:  # noqa: BLE001 -- preserve cancellation and redact role/route details.
        raise NativeRoles0056ObservationError(
            "native_roles_0056_observation_unavailable"
        ) from None
