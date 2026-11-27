"""Opt-in native PostgreSQL process restart with an isolated supervisor."""

import asyncio
import os
import ssl
import stat
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.pool import NullPool

from app.database.repositories import native_live_lifecycle_v1 as subject
from app.domain.native_live_intent_v1 import exact_live_intent_document_v1
from app.domain.source_primitives import sha
from app.okx_live import lifecycle_key_v1 as keys
from tests.integration import test_native_live_ledger_v1_pg as fixture
from tests.integration.test_native_live_lifecycle_v1_pg import (
    _live58_lab as _live58_lab,  # noqa: PLC0414 -- Register the underlying pytest fixture.
)
from tests.integration.test_native_live_lifecycle_v1_pg import (
    lifecycle_lab as lifecycle_lab,  # noqa: PLC0414 -- Register the shared pytest fixture.
)

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
_RESTART_SOCKET_ENV = "CTCC_NATIVE_RESTART_TEST_SOCKET"
_RESTART_SOCKET = Path("/run/tmp/ctcc-db0058-restart.sock")
_RESTART_REQUEST = b"CTCC_DB0058_RESTART_V1\n"
_RESTART_REPLY = b"CTCC_DB0058_RESTARTED_V1\n"


@pytest.fixture
def _graceful_restart_socket():
    path = Path(os.environ[_RESTART_SOCKET_ENV])
    assert path == _RESTART_SOCKET and path.resolve(strict=True) == path
    parent, endpoint = path.parent.lstat(), path.lstat()
    assert stat.S_ISDIR(parent.st_mode) and stat.S_ISSOCK(endpoint.st_mode)
    assert parent.st_uid == endpoint.st_uid == os.geteuid()
    assert (parent.st_mode | endpoint.st_mode) & 0o077 == 0
    return path


async def _graceful_restart_readback(owner, reservation_id, account_uid):
    assert type(owner.sync_engine.pool) is NullPool
    async with owner.connect() as connection, connection.begin():
        await connection.execute(
            text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        )
        await connection.execute(text("SET LOCAL TIME ZONE 'UTC'"))
        driver = (await connection.get_raw_connection()).driver_connection
        tls = driver._transport.get_extra_info("ssl_object")
        assert isinstance(tls, ssl.SSLObject)
        assert (
            tls.context.check_hostname and tls.context.verify_mode == ssl.CERT_REQUIRED
        )
        assert tls.server_hostname == owner.url.host
        peer = tls.getpeercert(binary_form=True)
        assert peer
        process = tuple(
            (
                await connection.execute(
                    text("""
            SELECT pg_catalog.pg_postmaster_start_time(), pg_catalog.pg_backend_pid(),
                   (pg_catalog.pg_control_system()).system_identifier::text,
                   current_setting('data_directory'), current_setting('cluster_name'),
                   current_setting('server_version_num'), d.oid::bigint, d.datdba::bigint,
                   current_user::text, session_user::text, d.datname::text,
                   host(inet_server_addr()), inet_server_port(), pg_is_in_recovery(),
                   s.ssl, s.version, (SELECT version_num FROM public.alembic_version)
              FROM pg_catalog.pg_database d JOIN pg_catalog.pg_stat_ssl s
                ON s.pid = pg_catalog.pg_backend_pid()
             WHERE d.datname = current_database()
            """)
                )
            ).one()
        )
        assert isinstance(process[0], datetime) and process[0].tzinfo is UTC
        assert isinstance(process[1], int) and process[1] > 0
        assert process[2].isdigit() and process[3] == "/run/data"
        assert process[5] == "170011"
        assert process[8:11] == (
            owner.url.username,
            owner.url.username,
            owner.url.database,
        )
        assert process[11:15] == ("127.0.0.1", owner.url.port, False, True)
        assert process[15] in ("TLSv1.2", "TLSv1.3") and process[16] == "0058"
        rows = tuple(
            (
                await connection.execute(
                    text("""
                SELECT to_jsonb(r)::text, to_jsonb(i)::text, to_jsonb(c)::text,
                       ARRAY(SELECT to_jsonb(t)::text FROM public.native_live_transitions_v1 t
                             WHERE t.reservation_id=r.reservation_id ORDER BY t.sequence)
                  FROM public.native_live_reservations_v1 r
                  JOIN public.native_live_intents_v1 i USING (reservation_id)
                  JOIN public.native_live_controls_v1 c
                    ON (c.environment,c.account_uid) = (r.environment,r.account_uid)
                 WHERE r.reservation_id=:rid AND r.environment='live' AND r.account_uid=:uid
                """),
                    {"rid": reservation_id, "uid": account_uid},
                )
            ).one()
        )
    return process, sha(peer), rows


@pytest.mark.skipif(
    _RESTART_SOCKET_ENV not in os.environ,
    reason="requires the isolated DB0058 graceful restart supervisor",
)
async def test_actual58_graceful_postgres_restart_preserves_pending_intent_and_stop(
    _graceful_restart_socket,
    lifecycle_lab,
    monkeypatch,
):
    """One physical restart with actual committed DATA and synthetic source/key handoff."""
    owner, writer, value, factory, pins, metadata, material = lifecycle_lab
    repository = subject.NativeLiveLifecycleRepositoryV1(factory, pins)
    key_owner = object()

    def synthetic_key_record(held):
        assert held is key_owner
        return {
            "state": {"reconciler_factory": factory, "reconciler_pins": pins},
            "document": {**metadata, "key_hex": material.hex()},
        }

    monkeypatch.setattr(keys, "_record", synthetic_key_record)
    rid, intent_json, intent_sha = exact_live_intent_document_v1(value)
    revision = (await repository.read_control_v1(key_owner))["revision"]
    stopped = await repository.inhibit_for_recovery_v1(key_owner)
    assert stopped == {
        "armed": False,
        "emergency_stop": True,
        "disarmed": True,
        "revision": revision + 1,
    }
    journal = await repository.read_journal_v1(key_owner, rid)
    assert journal.reservation_state == "reserved" and journal.resolution_sha256 is None
    assert journal.intent_json == intent_json and journal.intent_sha256 == intent_sha
    assert journal.intent.event_key == value.event_key and journal.proofs == ()
    assert journal.execution_authority is False
    pending = ((rid, "reserved", None, intent_json.decode("ascii"), intent_sha),)
    assert await repository.observe_pending_v1(key_owner) == pending
    intent = await writer.read_intent_data_v1(rid, expected_sha256=intent_sha)
    assert intent["admission"] == "DENY" and intent["execution_authority"] is False
    assert await fixture._counts(owner) == (1, 1, 1)
    before_process, before_peer, before_rows = await _graceful_restart_readback(
        owner, rid, value.account_uid
    )
    assert before_process[6:8] == (pins.database_oid, pins.owner_oid)

    # Exactly one request, once all fixture DB sessions have been closed.
    async with asyncio.timeout(45):
        reader, pipe = await asyncio.open_unix_connection(
            _graceful_restart_socket, limit=len(_RESTART_REPLY)
        )
        try:
            pipe.write(_RESTART_REQUEST)
            await pipe.drain()
            pipe.write_eof()
            assert await reader.readexactly(len(_RESTART_REPLY)) == _RESTART_REPLY
            assert await reader.read(1) == b""
        finally:
            pipe.close()
            await pipe.wait_closed()

    after_start = None
    seen_backends = {before_process[1]}
    for _ in range(2):
        process, peer, rows = await _graceful_restart_readback(
            owner, rid, value.account_uid
        )
        assert process[0] > before_process[0] and process[2:] == before_process[2:]
        if after_start is None:
            after_start = process[0]
        assert process[0] == after_start and process[1] not in seen_backends
        seen_backends.add(process[1])
        assert peer == before_peer and rows == before_rows
        assert await repository.read_control_v1(key_owner) == stopped
        assert await repository.observe_pending_v1(key_owner) == pending
        assert await repository.read_journal_v1(key_owner, rid) == journal
        assert (
            await writer.read_intent_data_v1(rid, expected_sha256=intent_sha) == intent
        )
    assert await fixture._counts(owner) == (1, 1, 1)
