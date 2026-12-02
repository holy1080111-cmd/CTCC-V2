"""Opt-in native DB0058 acceptance with synthetic inputs and TLS loopback only."""

import asyncio
import socket
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import count
from time import sleep, time_ns

import pytest
from sqlalchemy import event, text

from app.domain.native_clock import native_stamp
from app.domain.source_primitives import decode, sha, utc_from_ns
from tests.integration import test_native_live_operator_control_v1_pg as operator
from tests.unit.native_entry_worker_fixture_v1 import SyntheticClock
from tests.unit.native_physical_callgraph_fixture_v1 import (
    PhysicalWorkerFixture,
    ephemeral_certificate,
    loopback_server,
    physical,
    q,
)
from tests.unit.test_native_live_lifecycle_custody_v1 import _private_root_path
from tests.unit.test_qualification_market_bridge import v2_engine_source

_live58_unseeded_lab = operator._live58_unseeded_lab
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]
_CONTROL, _LOCAL = q._control, q._local
_LEDGER = q.ledger.NativeLiveLedgerDataRepositoryV1


def _fixture_clock(monkeypatch):
    origin = native_stamp()["monotonic_ns"]

    def stamp(clock):
        measured = native_stamp()
        measured["monotonic_ns"] -= origin
        clock.count = measured["monotonic_ns"] // 1_000_000
        clock.last_measured_utc_ns = measured["utc_ns"]
        clock.last = utc_from_ns(measured["utc_ns"])
        return measured

    def server_time_ms(clock):
        # A millisecond endpoint cannot echo a sub-millisecond request start.
        # Wait for the next representable wall time, then sample it independently.
        earliest_ms = (clock.last_measured_utc_ns + 999_999) // 1_000_000
        delay_ns = earliest_ms * 1_000_000 - time_ns()
        if delay_ns > 0:
            sleep(delay_ns / 1_000_000_000)
        measured_ms = native_stamp()["utc_ns"] // 1_000_000
        assert measured_ms >= earliest_ms
        return str(measured_ms)

    monkeypatch.setattr(SyntheticClock, "stamp", stamp)
    monkeypatch.setattr(SyntheticClock, "server_time_ms", server_time_ms)


def _fixture_resolver(monkeypatch, host, port):
    assert socket.if_nameindex() == [(1, "lo")]
    assert port == 443 and host.startswith("ctcc-final-") and host.endswith("-postgres")
    assert {
        result[4][0]
        for result in socket.getaddrinfo(host, 5432, socket.AF_INET, socket.SOCK_STREAM)
    } == {"127.0.0.1"}

    def resolve(name, service, *_args, **_kwargs):
        name = name.decode("ascii") if isinstance(name, bytes) else name
        assert (name, service) in ((host, 5432), ("openapi.okx.com", 443))
        return [
            (
                socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                ("127.0.0.1", service),
            )
        ]

    monkeypatch.setattr(socket, "getaddrinfo", resolve)


def _writer_trace(engine):
    trace, sessions = [], count(1)
    stages = {
        "insert into public.native_live_reservations_v1 ": "reserve",
        "insert into public.native_live_intents_v1 ": "intent",
        "insert into public.native_live_transitions_v1 ": "journal",
        "select i.intent_json,i.intent_sha256,r.state,": "readback",
        "select r.environment,r.account_uid,r.event_key,r.candidate_sha256,r.report_sha256,": "held_readback",
    }

    def connected(_connection, record):
        record.info["test_connection_serial"] = next(sessions)

    def executed(connection, _cursor, statement, *_args):
        sql = " ".join(statement.lower().split())
        for prefix, stage in stages.items():
            if sql.startswith(prefix):
                trace.append(
                    (
                        stage,
                        connection.info["test_connection_serial"],
                        native_stamp()["monotonic_ns"],
                    )
                )
                break

    event.listen(engine, "connect", connected)
    event.listen(engine, "after_cursor_execute", executed)
    return trace, connected, executed


def _assert_publication(worker):
    q._publication(worker.state)
    publication = worker.state["publication"]
    post_g12 = worker.state["current_public"]
    barrier = publication.publication_barrier
    assert publication.receipt.status == "written"
    assert len(publication.receipt.files) == 6
    assert post_g12.stage == "post_g12" and post_g12.publication_barrier == barrier
    assert worker.state["current_math"].pre_evidence_complete
    assert all(
        page.stamps[0].monotonic_ns > barrier.monotonic_ns
        for page in worker.view["current_pages"]
    )
    starts = []
    for item in post_g12.raw_files:
        if item.name.startswith("event-") and item.name.endswith(".json"):
            item_data = decode(item.raw)
            if item_data["kind"] in {"request", "ws_connect"}:
                starts.append(item_data["metadata"]["started"]["monotonic_ns"])
    assert starts and min(starts) > barrier.monotonic_ns
    return publication


async def _assert_committed_rows(owner, worker, publication, observed, trace):
    writes = [row for row in trace if row[0] in {"reserve", "intent", "journal"}]
    assert [row[0] for row in writes] == ["reserve", "intent", "journal"]
    assert len({row[1] for row in writes}) == 1
    reads = [row for row in trace if row[0] == "readback"]
    held = [row for row in trace if row[0] == "held_readback"]
    assert reads and held and reads[0][1] != writes[0][1]
    assert (
        writes[-1][2]
        < reads[0][2]
        < held[0][2]
        < observed["first_post_byte"]["monotonic_ns"]
    )

    intent = worker.state["entry_native_intent"]
    committed = worker.state["entry_native_readback"]
    assert intent.report_sha256 == publication.receipt.report_sha256
    assert intent.evidence_sha256 == sha(worker.state["publication_json"])
    assert intent.recheck_sha256 == worker.state["current_math"].evaluation_sha256
    assert (
        committed["admission"] == "DENY" and committed["execution_authority"] is False
    )
    async with owner.connect() as connection:
        rows = (
            await connection.execute(
                text("""
                SELECT r.state, r.event_key, r.candidate_sha256, r.risk_amount,
                       i.intent_json, i.intent_sha256, t.journal_sha256,
                       r.xmin::text, i.xmin::text, t.xmin::text
                  FROM public.native_live_reservations_v1 r
                  JOIN public.native_live_intents_v1 i USING(reservation_id)
                  JOIN public.native_live_transitions_v1 t USING(reservation_id)
                 WHERE t.sequence=1
            """)
            )
        ).all()
    assert len(rows) == 1
    state, event_key, candidate, risk, raw, digest, journal, *xids = tuple(rows[0])
    assert (state, event_key, candidate, risk) == (
        "reserved",
        intent.event_key,
        intent.candidate_sha256,
        max(intent.risk_samples),
    )
    assert digest == committed["intent_sha256"] == sha(raw.encode("ascii"))
    assert journal == committed["journal_sha256"] and len(set(xids)) == 1
    wire = decode(raw.encode("ascii"))["request_json"].encode("ascii")
    assert sha(wire) == observed["body_sha256"]


async def test_actual58_guarded_entry_commits_before_first_synthetic_tls_byte(
    monkeypatch,
    tmp_path,
    _live58_unseeded_lab,
):
    # The synthetic FVG tape needs two closed bars after its 15m setup.
    # At minute 55 the tape's recomputed higher-timeframe regime denies entry.
    now = datetime.now(UTC)
    assert now.minute % 15 >= 10 and now.minute < 55, (
        "synthetic FVG tape outside its reviewed window"
    )
    market = await asyncio.to_thread(v2_engine_source, "long", captured_at=now)
    owner, writer, writer_pins, operator_factory, operator_pins = _live58_unseeded_lab
    assert writer_pins.writer_oid != operator_pins.operator_oid
    engine = writer.kw["bind"]
    assert engine.url.port == 5432

    certificate, tls = ephemeral_certificate(_private_root_path(tmp_path))
    server, port, complete, observed = await loopback_server(tls)
    worker = None
    trace, connected, executed = _writer_trace(engine.sync_engine)
    try:
        _fixture_clock(monkeypatch)
        worker = PhysicalWorkerFixture(monkeypatch, tmp_path, market)
        worker.install_genuine_transport(certificate, monkeypatch)
        worker.factory, worker.pins = writer, writer_pins
        worker.cfg.update(
            writer_factory=writer,
            writer_pins=writer_pins,
            operator_factory=operator_factory,
            operator_pins=operator_pins,
        )
        # Match the existing coordinator's NUMERIC(60,20) cap representation
        # before the first persisted control and byte-exact independent readback.
        worker.state["caps"] = tuple(
            amount.quantize(Decimal("1e-20")) for amount in worker.state["caps"]
        )
        worker.state["lease_until"] = datetime.now(UTC) + timedelta(
            seconds=q.CHALLENGE_SECONDS + q.ARM_SECONDS + 30
        )
        # The base fixture establishes only synthetic external inputs. Restore
        # original SQL methods before entering the unmodified worker.
        monkeypatch.setattr(q, "_control", _CONTROL)
        monkeypatch.setattr(q, "_local", _LOCAL)
        monkeypatch.setattr(q.ledger, "NativeLiveLedgerDataRepositoryV1", _LEDGER)

        def replay_fixture_financial(source, *, key):
            assert source is worker.financial and key is q.financial._KEY
            assert (
                worker.facts.source_revision_sha256
                == worker.view["source_revision_sha256"]
            )
            return worker.facts

        monkeypatch.setattr(
            q.financial,
            "_replay_owned_live_financial_epoch_v1",
            replay_fixture_financial,
        )
        _fixture_resolver(monkeypatch, engine.url.host, port)
        physical._require_vendor_state_v1()
        _, handle = await q._ENTRY_RUN_BODY_SOURCE_V1(worker.session)
        await asyncio.wait_for(complete.wait(), timeout=3)
        assert (
            observed["local_synthetic_http_posts"]
            == observed["accepted_local_tls_connections"]
            == 1
        )
        assert observed.get("server_failure_class") is None
        received = physical._record(handle)
        assert received["response_checked"] is True
        assert received.get("durable_inhibit_unconfirmed") is not True
        assert type(received.get("settled_disarm_successor")) is dict

        publication = _assert_publication(worker)
        await _assert_committed_rows(owner, worker, publication, observed, trace)
        with pytest.raises(ValueError):
            await q._ENTRY_RUN_BODY_SOURCE_V1(worker.session)
        assert observed["local_synthetic_http_posts"] == 1
    finally:
        event.remove(engine.sync_engine, "after_cursor_execute", executed)
        event.remove(engine.sync_engine, "connect", connected)
        server.close()
        await server.wait_closed()
        if worker is not None:
            for gate, record in tuple(physical._GATES.items()):
                if getattr(record.get("facts"), "session_factory", None) is writer:
                    physical._GATES.pop(gate, None)
            worker.close()
