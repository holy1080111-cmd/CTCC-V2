"""Actual local HTTP/worker tests with explicit inert core seams; no Live Arm.

Fake sessions model one original worker and retain a synthetic journal across
late cleanup failure. They are never accepted by the genuine source boundary.
"""

import asyncio
import json
import re
import shutil
import subprocess
from contextlib import asynccontextmanager
from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException

from app.api import native_live_manual_v1 as subject
from app.api import security
from app.dashboard.native_live_manual_v1 import render_live_manual_dashboard_v1

TOKEN = "synthetic-live-http-only-access-000000000000"
RESERVATION = "a" * 64
CHALLENGE = "b" * 64

_STOP_DASHBOARD_PROBE = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const watchdog = setTimeout(() => {
  console.error('STOP_DASHBOARD_PROBE_DEADLINE');
  process.exitCode = 1;
}, Number(process.argv[3]));
console.error('STOP_DASHBOARD_PROBE_LOADING');
const script = require('node:fs').readFileSync(process.argv[2], 'utf8');
const controls = new Map(), replies = [], calls = [];
const get = id => {
  if (!controls.has(id)) controls.set(id, { value:'', checked:false, hidden:false, disabled:false, events:{},
    addEventListener(name, listener) { this.events[name] = listener; },
    replaceChildren(...children) { this.children=children; } });
  return controls.get(id);
};
function deferred() {
  let resolve;
  const promise = new Promise(done => { resolve = done; });
  return { promise, resolve };
}
const token = 'synthetic-local-ui-token';
const result = (value, code=200) => ({ ok:code===200, status:code, json:async()=>value });
const snapshot = (job, ready=false) => ({ job, startup_inhibit_confirmed:ready, setup_status:'STOPPED_DEFAULT_OFF', execution_authority:false });
const id = 'a'.repeat(32), nextId = 'b'.repeat(32);
const challenge = {
  challenge_id:'c'.repeat(64), instrument_id:'BTC-USDT-SWAP', direction:'long',
  account_label:'…0001', caps:['0.25','0.25','25','25'], existing_leverage:3,
  challenge_expires_at:'2030-01-01T00:00:00Z', arm_seconds:30,
  arm_phrase:'synthetic-arm', clear_stop_phrase:'synthetic-clear', controlled_exit_phrase:'',
  controlled_exit_seconds:0, controlled_exit_requested:false
};
const state = (operation_id, status, activeChallenge=null) => snapshot({ operation_id,status,challenge:activeChallenge,result:null });
const preflight = (direction='long') => ({
  schema:'ctcc.native_live.pre_arm_preflight.v1',status:'OBSERVED_STOPPED',
  instrument_id:'BTC-USDT-SWAP',direction,
  checks:{database_roles:true,stopped_control:true,no_local_holds:true,account_identity:true,
    key_permissions:true,exchange_flat:true,fresh_account_source:true,risk_caps:true,
    dedicated_credential:null,financial_epoch:null},
  observed_at:'2030-01-01T00:00:00.123456+00:00',
  execution_authority:false,order_writes:0,micro_live_ready_awaiting_operator_arm:false
});
vm.runInNewContext(script, {
  document:{getElementById:get,createElement:()=>({textContent:''})}, window:{addEventListener(){}},
  setTimeout:()=>1, clearTimeout:()=>{},
  fetch:async(path, options)=>{
    const route = path.replace('/api/live-tool/', '');
    const [expected, response] = replies.shift();
    assert.equal(route, expected);
    assert.equal(options.headers['X-CTCC-Token'], token);
    calls.push({route, body:options.body && JSON.parse(options.body)});
    return await response;
  },
});
const click = (name, route, response) => {
  assert.equal(get(name).disabled, false, name + ' is unavailable');
  replies.push([route, response]);
  return get(name).events.click();
};
function fillPhrases() {
  get('armPhrase').value=challenge.arm_phrase;
  get('clearPhrase').value=challenge.clear_stop_phrase;
  get('armPhrase').events.input();
}
console.error('STOP_DASHBOARD_PROBE_RUNNING');
(async()=>{
  assert.equal(calls.length,0);
  get('token').value=token;
  get('instrument').value='BTC-USDT-SWAP';
  get('direction').value='long';
  await click('refresh', 'status', result(snapshot(null,true)));
  await click('preflight','preflight',result(preflight()));
  assert.deepEqual(calls.at(-1).body,{instrument_id:'BTC-USDT-SWAP',direction:'long',include_financial:false});
  assert.match(get('preflightState').textContent,/已讀取，Live 保持停止/);
  assert.equal(get('preflightChecks').hidden,false);
  assert.equal(get('preflightChecks').children.filter(child=>child.textContent==='尚未驗證').length,2);
  assert.equal(get('approval').hidden,true);
  assert.equal(get('prepare').disabled,false);

  const pendingPreflight=deferred();
  const checking=click('preflight','preflight',pendingPreflight.promise);
  get('direction').value='short';get('direction').events.change();
  pendingPreflight.resolve(result(preflight()));
  await checking;
  assert.equal(get('preflightChecks').hidden,true);
  assert.match(get('preflightState').textContent,/尚未檢查/);

  const blocked=preflight('short');
  blocked.status='BLOCKED';blocked.checks.no_local_holds=false;
  await click('preflight','preflight',result(blocked));
  assert.deepEqual(calls.at(-1).body,{instrument_id:'BTC-USDT-SWAP',direction:'short',include_financial:false});
  assert.match(get('preflightState').textContent,/讀取受阻/);
  assert.ok(get('preflightChecks').children.some(child=>child.textContent==='未符合'));
  assert.equal(get('prepare').disabled,false);

  await click('preflight','preflight',result({...blocked,execution_authority:true}));
  assert.equal(get('preflightChecks').hidden,true);
  assert.match(get('preflightState').textContent,/尚未確認/);
  assert.equal(get('approve').disabled,true);
  get('includeFinancial').checked=true;get('includeFinancial').events.change();
  const missingFinancial=preflight('short');
  missingFinancial.status='BLOCKED';
  await click('preflight','preflight',result(missingFinancial));
  assert.equal(calls.at(-1).body.include_financial,true);
  assert.match(get('preflightState').textContent,/讀取受阻/);
  const verifiedFinancial=preflight('short');
  verifiedFinancial.checks.financial_epoch=true;
  await click('preflight','preflight',result(verifiedFinancial));
  assert.match(get('preflightState').textContent,/已讀取，Live 保持停止/);
  assert.equal(get('preflightChecks').children.filter(child=>child.textContent==='尚未驗證').length,1);
  get('includeFinancial').checked=false;get('includeFinancial').events.change();
  assert.equal(get('preflightChecks').hidden,true);
  await click('preflight','preflight',result(blocked));
  assert.equal(get('preflightChecks').hidden,false);
  const pendingPrepare=deferred();
  const preparing=click('prepare','prepare',pendingPrepare.promise);
  assert.equal(get('preflightChecks').hidden,true);
  assert.equal(get('stop').disabled,true);
  await click('refresh','status',result(state(id,'AWAITING_HUMAN_ARM',challenge)));
  const previousRead=deferred();
  const reading=click('refresh','status',previousRead.promise);
  const pendingStop=deferred();
  const stopping=click('stop','stop',pendingStop.promise);
  assert.deepEqual(calls.at(-1).body,{operation_id:id});
  assert.equal(get('approve').disabled,true);
  assert.equal(get('prepare').disabled,true);
  assert.equal(get('stop').disabled,true);
  await get('stop').events.click();
  assert.equal(calls.filter(call=>call.route==='stop').length,1);
  pendingStop.resolve(result(state(id,'STOP_REQUESTED')));
  await stopping;
  previousRead.resolve(result(state(id,'AWAITING_HUMAN_ARM',challenge)));
  pendingPrepare.resolve(result(state(id,'PREPARING_READ_ONLY')));
  await Promise.all([reading,preparing]);
  assert.equal(get('state').textContent,'已要求停止');
  assert.equal(get('approval').hidden,true);

  await click('refresh','status',result(state(nextId,'AWAITING_HUMAN_ARM',challenge)));
  await click('refresh','status',result({},503));
  assert.equal(get('state').textContent,'狀態尚未確認');
  assert.equal(get('approve').disabled,true);
  assert.equal(get('prepare').disabled,true);
  assert.equal(get('stop').disabled,false);
  await click('refresh','status',result(state(nextId,'AWAITING_HUMAN_ARM',challenge)));
  fillPhrases();
  const pendingApproval=deferred();
  const approving=click('approve','approve',pendingApproval.promise);
  assert.equal(get('stop').disabled,false);
  await click('stop','stop',result({},409));
  assert.equal(get('stop').disabled,false);
  assert.equal(get('approval').hidden,true);
  assert.equal(get('armPhrase').value,'');
  assert.equal(get('state').textContent,'狀態尚未確認');
  assert.notEqual(get('notice').textContent,'已要求停止');

  pendingApproval.resolve(result(state(nextId,'RUNNING_ONCE')));
  await approving;
  assert.equal(get('state').textContent,'狀態尚未確認');
  await click('refresh','status',result(state(nextId,'AWAITING_HUMAN_ARM',challenge)));
  fillPhrases();
  assert.equal(get('approve').disabled,true);
  await click('stop','stop',result(state(nextId,'STOP_REQUESTED')));
  assert.deepEqual(calls.at(-1).body,{operation_id:nextId});
  assert.equal(get('approval').hidden,true);
  assert.equal(get('state').textContent,'已要求停止');
  assert.equal(calls.filter(call=>call.route==='approve').length,1);
  assert.equal(calls.filter(call=>call.route==='prepare').length,1);
  assert.equal(calls.filter(call=>call.route==='stop').length,3);
  assert.equal(replies.length,0);
  console.log('PASS');
})().catch(error=>{console.error(error);process.exitCode=1;})
    .finally(()=>clearTimeout(watchdog));
"""


def _run_dashboard_stop_probe(tmp_path, script, *, watchdog_ms=5000):
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is unavailable for the browser-script regression")
    probe = tmp_path / "live-stop-probe.cjs"
    dashboard = tmp_path / "live-dashboard.js"
    probe.write_text(_STOP_DASHBOARD_PROBE, encoding="utf-8")
    dashboard.write_text(script, encoding="utf-8")
    return subprocess.run(
        [node, str(probe), str(dashboard), str(watchdog_ms)],
        stdin=subprocess.DEVNULL,
        text=True,
        encoding="utf-8",
        capture_output=True,
        timeout=45,
        check=False,
    )


def test_live_dashboard_can_stop_while_another_response_is_pending(tmp_path):
    page = render_live_manual_dashboard_v1().body.decode()
    script = re.search(r"<script[^>]*>(.*?)</script>", page, re.DOTALL)[1]
    result = _run_dashboard_stop_probe(tmp_path, script)
    assert result.returncode == 0 and result.stdout.strip() == "PASS", result.stderr


def test_live_dashboard_probe_refuses_an_unsettled_response(tmp_path):
    script = (
        "document.getElementById('refresh').addEventListener("
        "'click', () => new Promise(() => {}));"
    )
    result = _run_dashboard_stop_probe(tmp_path, script, watchdog_ms=100)
    assert result.returncode == 1 and not result.stdout
    assert result.stderr.splitlines()[-1:] == ["STOP_DASHBOARD_PROBE_DEADLINE"]


def _data():
    return {
        "schema": "ctcc.native_live.lifecycle_receipt.v1",
        "status": "RECONCILED_FLAT",
        "reservation_id": RESERVATION,
        "report_id": None,
        "risk_hold_retained": False,
        "protection_verified": None,
        "emergency_stop": True,
        "disarmed": True,
        "execution_authority": False,
    }


def _challenge():
    return {
        "schema": "ctcc.native_live.operator_challenge.v1",
        "challenge_id": CHALLENGE,
        "instrument_id": "BTC-USDT-SWAP",
        "strategy": "trend_pullback",
        "direction": "long",
        "account_label": "…0001",
        "arm_phrase": "ARM_OKX_LIVE_REAL_MONEY:cccccccccccccccccccccccccccccccc",
        "clear_stop_phrase": "CLEAR_OKX_LIVE_STOP:cccccccccccccccccccccccccccccccc",
        "controlled_exit_phrase": "",
        "caps": [
            "0.25000000000000000000",
            "0.25000000000000000000",
            "25.00000000000000000000",
            "25.00000000000000000000",
        ],
        "existing_leverage": 3,
        "controlled_exit_requested": False,
        "controlled_exit_seconds": 0,
        "challenge_expires_at": "2026-11-20T00:00:00+00:00",
        "arm_seconds": 30,
        "maximum_submissions": 1,
        "candidate_created": False,
        "controlled_exit_authorized": False,
        "execution_authority": False,
        "credential_session_sha256": "DO_NOT_EXPOSE_SESSION",
        "account_uid": "DO_NOT_EXPOSE_UID",
    }


def _request():
    return subject.PrepareRequest(
        instrument_id="BTC-USDT-SWAP",
        strategy="trend_pullback",
        direction="long",
        controlled_exit_requested=False,
    )


def _approval(worker):
    return subject.ApprovalRequest(
        operation_id=worker.job["operation_id"],
        challenge_id=CHALLENGE,
        arm_phrase="ARM_OKX_LIVE_REAL_MONEY:cccccccccccccccccccccccccccccccc",
        clear_stop_phrase="CLEAR_OKX_LIVE_STOP:cccccccccccccccccccccccccccccccc",
        controlled_exit_phrase="",
    )


class SyntheticQualificationError(ValueError):
    pass


class FakeCore:
    def __init__(self, *, late_failure=False, pause_open=False):
        self.events = []
        self.journal = []
        self.session = None
        self.task = None
        self.future = None
        self.late_failure = late_failure
        self.entered = asyncio.Event()
        self.open_gate = asyncio.Event()
        if not pause_open:
            self.open_gate.set()
        self.runtime = SimpleNamespace(
            configured_live_runtime_v1=self.runtime_context,
            inhibit_configured_live_runtime_v1=self.inhibit,
        )
        self.qualification = SimpleNamespace(
            open_live_operator_session_v1=self.source_context,
            run_owned_live_operator_once_v1=self.run,
            signal_live_operator_approval_v1=self.approve,
            revoke_live_operator_session_v1=self.revoke,
            OwnedLiveQualificationError=SyntheticQualificationError,
        )
        self.lifecycle = SimpleNamespace(
            reconcile_owned_live_postsubmit_v1=self.reconcile,
            live_lifecycle_public_projection_v1=lambda receipt: receipt,
            observe_live_lifecycle_tasks_v1=self.observe,
            reconcile_pending_owned_live_intent_v1=self.recover,
        )

    @asynccontextmanager
    async def runtime_context(self):
        self.events.append("runtime_open")
        try:
            yield object()
        finally:
            self.events.append("runtime_closed")

    async def inhibit(self, _owner):
        self.events.append("startup_inhibit")
        return {
            "schema": "ctcc.native_live.startup_inhibit_data.v1",
            "armed": False,
            "emergency_stop": True,
            "control_present": False,
            "readback_sha256": None,
            "account_complete": False,
            "exchange_flat_verified": False,
            "execution_authority": False,
        }

    @asynccontextmanager
    async def source_context(self, _owner, **_arguments):
        self.task = asyncio.current_task()
        self.entered.set()
        await self.open_gate.wait()
        self.future = asyncio.get_running_loop().create_future()
        self.session = SimpleNamespace(challenge_data=json.dumps(_challenge()).encode())
        try:
            self.events.append("source_open")
            yield self.session
        finally:
            self.events.append("source_stopped")
            if not self.future.done():
                self.future.cancel()
            if self.late_failure:
                raise OSError("DO_NOT_EXPOSE_PRIVATE_PATH")

    async def run(self, session):
        assert session is self.session and asyncio.current_task() is self.task
        if await self.future is not True:
            raise ValueError("synthetic_revoke")
        self.events.append("synthetic_submit_once")
        return object(), object()

    def approve(self, **body):
        assert asyncio.current_task() is not self.task
        if (
            body["arm_phrase"]
            != "ARM_OKX_LIVE_REAL_MONEY:cccccccccccccccccccccccccccccccc"
        ):
            raise ValueError("DO_NOT_EXPOSE_PRIVATE_KEY")
        self.future.set_result(True)

    def revoke(self, session):
        assert session is self.session
        self.events.append("synchronous_revoke")
        if not self.future.done():
            self.future.cancel()

    async def reconcile(self, _qualified, _physical):
        assert asyncio.current_task() is self.task
        self.journal.append(_data())
        self.events.append("synthetic_journal_committed")
        return _data()

    async def observe(self):
        return tuple(self.journal)

    async def recover(self, reservation_id):
        assert reservation_id == RESERVATION
        self.events.append("read_only_recovery")
        return _data()


def _install(monkeypatch, core):
    monkeypatch.setattr(
        subject, "_modules", lambda: (core.runtime, core.qualification, core.lifecycle)
    )
    monkeypatch.setattr(subject, "_runtime", lambda: core.runtime)
    monkeypatch.setattr(
        security,
        "get_settings",
        lambda: SimpleNamespace(
            api_token_is_safe=True,
            api_token_value=TOKEN,
        ),
    )


@pytest.mark.asyncio
async def test_actual_http_default_surface_authentication_and_secret_redaction(
    monkeypatch,
):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    application = subject._build_app(worker)
    async with (
        application.router.lifespan_context(application),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application),
            base_url="http://127.0.0.1",
        ) as client,
    ):
        page = await client.get("/")
        assert page.status_code == 200 and "Live 人工操作" in page.text
        assert "frame-ancestors 'none'" in page.headers["Content-Security-Policy"]
        assert page.headers["cache-control"] == "no-store"
        assert (await client.get("/api/live-tool/status")).status_code == 401
        headers = {"X-CTCC-Token": TOKEN}
        status = await client.get("/api/live-tool/status", headers=headers)
        assert status.json()["startup_inhibit_confirmed"] is True
        assert status.json()["micro_live_acceptance"] == "NOT_PERFORMED"
        response = await client.post(
            "/api/live-tool/prepare",
            headers=headers,
            json={**_request().model_dump(), "secret": "DO_NOT_ECHO_TOKEN"},
        )
        assert response.status_code == 422 and "DO_NOT_ECHO" not in response.text
        for path in (
            "/docs",
            "/openapi.json",
            "/api/okx-live/order",
            "/api/live-tool/arm",
        ):
            assert (await client.post(path, headers=headers)).status_code == 404
    assert core.events == ["runtime_open", "startup_inhibit", "runtime_closed"]


@pytest.mark.asyncio
async def test_setup_single_flight_refuses_other_setup_and_job_admissions(monkeypatch):
    core = FakeCore()
    entered = asyncio.Event()
    finish = asyncio.Event()

    async def setup(owner):
        if not entered.is_set():
            entered.set()
            await finish.wait()
        return await core.inhibit(owner)

    core.runtime.inhibit_configured_live_runtime_v1 = setup
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    checking = asyncio.create_task(worker.initialize())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert worker.snapshot()["setup_status"] == "CHECKING_PRIVATE_SETUP"
        assert worker.snapshot()["startup_inhibit_confirmed"] is False
        with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
            await worker.initialize()
        with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
            worker.start(_request())
        with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
            worker.reconcile(subject.ReconcileRequest(reservation_id=RESERVATION))
        assert worker.task is None and worker.job is None
        assert core.events == ["runtime_open"]
    finally:
        finish.set()
        settled = await checking

    assert settled["startup_inhibit_confirmed"] is True
    assert settled["execution_authority"] is False
    worker.start(_request())
    await asyncio.wait_for(core.entered.wait(), 2)
    assert worker.snapshot()["startup_inhibit_confirmed"] is False
    with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
        await worker.initialize()
    worker.stop(worker.job["operation_id"])
    await worker.task
    assert worker.job["status"] == "STOPPED_BEFORE_ARM"
    assert worker.snapshot()["startup_inhibit_confirmed"] is False
    with pytest.raises(HTTPException, match="live_tool_setup_unavailable"):
        worker.start(_request())
    assert core.events.count("startup_inhibit") == 1
    assert "synthetic_submit_once" not in core.events


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
async def test_refused_setup_leaves_no_readiness_and_allows_a_new_setup(
    monkeypatch, cancelled
):
    core = FakeCore()
    entered = asyncio.Event()
    finish = asyncio.Event()

    async def setup(owner):
        if not entered.is_set():
            entered.set()
            await finish.wait()
            raise OSError("DO_NOT_EXPOSE_PRIVATE_SETUP_FAILURE")
        return await core.inhibit(owner)

    core.runtime.inhibit_configured_live_runtime_v1 = setup
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    checking = asyncio.create_task(worker.initialize())
    await asyncio.wait_for(entered.wait(), 2)
    if cancelled:
        checking.cancel()
        with pytest.raises(asyncio.CancelledError):
            await checking
    else:
        finish.set()
        refused = await checking
        assert "DO_NOT_EXPOSE" not in json.dumps(refused)

    assert core.events == ["runtime_open", "runtime_closed"]
    stopped = worker.snapshot()
    assert stopped["setup_status"] == "PRIVATE_SETUP_OR_STOP_UNCONFIRMED"
    assert (
        stopped["startup_inhibit_confirmed"] is stopped["execution_authority"] is False
    )
    with pytest.raises(HTTPException, match="live_tool_setup_unavailable"):
        worker.start(_request())
    retried = await worker.initialize()
    assert retried["setup_status"] == "STOPPED_DEFAULT_OFF"
    assert retried["startup_inhibit_confirmed"] is True
    assert retried["execution_authority"] is False
    assert core.events == [
        "runtime_open",
        "runtime_closed",
        "runtime_open",
        "startup_inhibit",
        "runtime_closed",
    ]


@pytest.mark.asyncio
async def test_same_worker_retains_source_and_http_only_signals_once(monkeypatch):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.start(_request())
    await asyncio.sleep(0)
    assert worker.job["status"] == "AWAITING_HUMAN_ARM"
    assert worker.ready is False and "synthetic_submit_once" not in core.events
    raw = json.dumps(worker.snapshot())
    assert "DO_NOT_EXPOSE" not in raw
    with pytest.raises(HTTPException):
        worker.start(_request())
    worker.approve(_approval(worker))
    with pytest.raises(HTTPException):
        worker.approve(_approval(worker))
    await worker.task
    assert worker.job["status"] == "RECONCILED_FLAT"
    assert core.events[-4:] == [
        "synthetic_submit_once",
        "synthetic_journal_committed",
        "source_stopped",
        "runtime_closed",
    ]
    assert worker.job["challenge"] is None
    terminal = worker.snapshot()
    assert worker.stop(worker.job["operation_id"]) == terminal
    assert "synchronous_revoke" not in core.events


@pytest.mark.asyncio
async def test_stop_revokes_before_cleanup_and_never_submits(monkeypatch):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.start(_request())
    await asyncio.sleep(0)
    worker.stop(worker.job["operation_id"])
    assert core.events[-1] == "synchronous_revoke"
    await worker.task
    assert "synthetic_submit_once" not in core.events
    assert worker.job["status"] == "STOPPED_BEFORE_ARM"


@pytest.mark.asyncio
async def test_stop_during_source_open_revokes_before_challenge_or_dispatch(
    monkeypatch,
):
    core = FakeCore(pause_open=True)
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.start(_request())
    await core.entered.wait()
    worker.stop(worker.job["operation_id"])
    core.open_gate.set()
    await worker.task
    assert "synchronous_revoke" in core.events
    assert "synthetic_submit_once" not in core.events
    assert worker.job["challenge"] is None


@pytest.mark.asyncio
async def test_stop_and_shutdown_await_runtime_exit_after_source_is_closed(monkeypatch):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    runtime_exiting = asyncio.Event()
    release_runtime = asyncio.Event()

    @asynccontextmanager
    async def runtime_context():
        async with core.runtime_context() as owner:
            yield owner
            assert core.events[-1] == "source_stopped"
            runtime_exiting.set()
            await release_runtime.wait()

    def refuse_closed_session(_session):
        raise AssertionError("only active source sessions can be revoked")

    core.runtime.configured_live_runtime_v1 = runtime_context
    worker.start(_request())
    await asyncio.sleep(0)
    worker.approve(_approval(worker))
    await asyncio.wait_for(runtime_exiting.wait(), timeout=2)
    core.qualification.revoke_live_operator_session_v1 = refuse_closed_session
    try:
        stopped = worker.stop(worker.job["operation_id"])
        assert stopped["job"]["status"] == "STOP_REQUESTED"
        assert stopped["job"]["result"] is None
        shutdown = asyncio.create_task(worker.shutdown())
        await asyncio.sleep(0)
        assert not shutdown.done()
    finally:
        release_runtime.set()
    await asyncio.wait_for(shutdown, timeout=2)
    assert core.events[-1] == "runtime_closed"
    assert worker.job["status"] == "RECONCILED_FLAT"
    assert worker.job["result"] == _data()


@pytest.mark.asyncio
async def test_late_context_failure_keeps_committed_journal_and_denies_success(
    monkeypatch,
):
    core = FakeCore(late_failure=True)
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.start(_request())
    await asyncio.sleep(0)
    worker.approve(_approval(worker))
    await worker.task
    assert core.journal == [_data()]
    assert worker.job["status"] == "UNCERTAIN" and worker.job["result"] is None
    assert "DO_NOT_EXPOSE" not in json.dumps(worker.snapshot())
    assert (await worker.journal())["items"] == [_data()]
    terminal = worker.snapshot()
    assert worker.stop(worker.job["operation_id"]) == terminal


@pytest.mark.asyncio
async def test_restart_is_stopped_and_reconciliation_never_enters_submit(monkeypatch):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.reconcile(subject.ReconcileRequest(reservation_id=RESERVATION))
    await worker.task
    assert worker.job["status"] == "RECONCILED_FLAT"
    assert "read_only_recovery" in core.events
    assert (
        "source_open" not in core.events and "synthetic_submit_once" not in core.events
    )
    restarted = subject.LiveToolWorker()
    await restarted.initialize()
    assert (
        restarted.job is None
        and restarted.snapshot()["micro_live_acceptance"] == "NOT_PERFORMED"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "value",
    [None, [], tuple(_data() for _ in range(101)), ({**_data(), "private": "secret"},)],
)
async def test_unknown_or_oversized_journal_never_becomes_empty_success(
    monkeypatch, value
):
    core = FakeCore()

    async def observe():
        return value

    core.lifecycle.observe_live_lifecycle_tasks_v1 = observe
    _install(monkeypatch, core)
    with pytest.raises(HTTPException, match="live_journal_unconfirmed"):
        await subject.LiveToolWorker().journal()


def test_static_dashboard_has_no_automatic_requests_or_saved_credentials():
    first, second = render_live_manual_dashboard_v1(), render_live_manual_dashboard_v1()
    html = first.body.decode()
    assert (
        first.headers["content-security-policy"]
        != second.headers["content-security-policy"]
    )
    assert "__NONCE__" not in html
    for forbidden in (
        "localStorage",
        "sessionStorage",
        "document.cookie",
        "innerHTML",
        "setInterval",
        "location.search",
    ):
        assert forbidden not in html
    assert 'value="ARM_' not in html
    assert "credentials:'omit'" in html and "redirect:'error'" in html
    assert "只在此視窗暫時使用" in html
    assert "確認後 120 秒內，僅允許一次受控平倉" in html


@pytest.mark.parametrize("value", (None, False, "120", 119, 121, -1))
def test_exit_duration_must_be_explicit_exact_and_cannot_be_defaulted(value):
    challenge = _challenge()
    challenge.update(
        controlled_exit_requested=True,
        controlled_exit_seconds=value,
        controlled_exit_phrase="CLOSE_OKX_LIVE_MICRO_POSITION:" + "c" * 32,
    )
    with pytest.raises(HTTPException):
        subject._challenge(json.dumps(challenge).encode())


def test_exit_duration_projection_matches_separate_confirmation_and_missing_duration_refuses():
    challenge = _challenge()
    challenge.update(
        controlled_exit_requested=True,
        controlled_exit_seconds=120,
        controlled_exit_phrase="CLOSE_OKX_LIVE_MICRO_POSITION:" + "c" * 32,
    )
    assert (
        subject._challenge(json.dumps(challenge).encode())["controlled_exit_seconds"]
        == 120
    )
    del challenge["controlled_exit_seconds"]
    with pytest.raises(HTTPException):
        subject._challenge(json.dumps(challenge).encode())


@pytest.mark.parametrize(
    "bad",
    [
        "NaN",
        "Infinity",
        "-1",
        "0",
        "0.25000000000000000001",
        "1E-21",
        "1E+99",
        "9" * 100,
        "1/4",
        0.25,
        True,
    ],
)
def test_source_decimal_caps_reject_unknown_nonfinite_oversized_or_weakened_values(bad):
    value = _challenge()
    value["caps"][0] = bad
    with pytest.raises(HTTPException):
        subject._challenge(json.dumps(value).encode())


def test_source_twenty_decimal_caps_and_tiny_exponent_are_displayed_exactly():
    value = _challenge()
    assert subject._challenge(json.dumps(value).encode())["caps"] == [
        "0.25",
        "0.25",
        "25",
        "25",
    ]
    value["caps"][0] = "1E-20"
    projected = subject._challenge(json.dumps(value).encode())
    assert projected["caps"][0] == "0.00000000000000000001"
    assert value["caps"][0] == "1E-20"  # Original source DATA is unchanged.


@pytest.mark.asyncio
async def test_actual_asgi_prepare_approve_stop_journal_and_reconcile_all_use_one_worker(
    monkeypatch,
):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    application = subject._build_app(worker)
    headers = {"X-CTCC-Token": TOKEN}
    async with (
        application.router.lifespan_context(application),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application), base_url="http://127.0.0.1"
        ) as client,
    ):
        prepared = await client.post(
            "/api/live-tool/prepare", headers=headers, json=_request().model_dump()
        )
        assert prepared.status_code == 202
        await asyncio.sleep(0)
        current = (await client.get("/api/live-tool/status", headers=headers)).json()
        assert (
            current["job"]["status"] == "AWAITING_HUMAN_ARM"
            and "synthetic_submit_once" not in core.events
        )
        approved = await client.post(
            "/api/live-tool/approve",
            headers=headers,
            json=_approval(worker).model_dump(),
        )
        assert approved.status_code == 200
        await worker.task
        assert worker.job["status"] == "RECONCILED_FLAT"
        journal = await client.get("/api/live-tool/journal", headers=headers)
        assert journal.json()["items"] == [_data()]
        recovered = await client.post(
            "/api/live-tool/reconcile",
            headers=headers,
            json={"reservation_id": RESERVATION},
        )
        assert recovered.status_code == 202
        await worker.task
        assert (
            core.events.count("synthetic_submit_once") == 1
            and "read_only_recovery" in core.events
        )
        await client.post("/api/live-tool/check-setup", headers=headers)
        await client.post(
            "/api/live-tool/prepare", headers=headers, json=_request().model_dump()
        )
        await asyncio.sleep(0)
        stopped = await client.post(
            "/api/live-tool/stop",
            headers=headers,
            json={"operation_id": worker.job["operation_id"]},
        )
        assert stopped.status_code == 200
        await worker.task
        assert (
            worker.job["status"] == "STOPPED_BEFORE_ARM"
            and core.events.count("synthetic_submit_once") == 1
        )


@pytest.mark.asyncio
async def test_actual_remote_peer_cannot_use_loopback_host_header(monkeypatch):
    core = FakeCore()
    _install(monkeypatch, core)
    application = subject._build_app()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=application, client=("203.0.113.10", 12000)),
        base_url="http://127.0.0.1",
    ) as client:
        response = await client.get(
            "/api/live-tool/status", headers={"X-CTCC-Token": TOKEN}
        )
    assert response.status_code == 403 and response.json() == {
        "detail": "live_tool_loopback_required"
    }
    assert core.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,status",
    [
        ("native_live_initial_qualification_wait_or_fail", "WAIT"),
        ("native_live_post_g12_cancelled", "CANCELLED"),
        ("native_live_human_challenge_expired", "EXPIRED"),
    ],
)
async def test_known_pre_intent_rejection_has_truthful_status_after_successful_cleanup(
    monkeypatch, code, status
):
    core = FakeCore()

    async def fail(_session):
        raise SyntheticQualificationError(code)

    core.qualification.run_owned_live_operator_once_v1 = fail
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.start(_request())
    await worker.task
    assert worker.job["status"] == status and worker.job["error"] is None
    assert "synthetic_submit_once" not in core.events and core.events[-2:] == [
        "source_stopped",
        "runtime_closed",
    ]


@pytest.mark.asyncio
async def test_late_cleanup_failure_does_not_relabel_wait_as_a_confirmed_safe_stop(
    monkeypatch,
):
    core = FakeCore(late_failure=True)

    async def fail(_session):
        raise SyntheticQualificationError(
            "native_live_initial_qualification_wait_or_fail"
        )

    core.qualification.run_owned_live_operator_once_v1 = fail
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()
    worker.start(_request())
    await worker.task
    assert worker.job["status"] == "UNCERTAIN" and worker.job["result"] is None


def _preflight_observation(request, *, blocked=False, financial=None):
    return {
        "schema": "ctcc.native_live.pre_arm_preflight.v1",
        "status": (
            "BLOCKED"
            if blocked or (request.include_financial and financial is not True)
            else "OBSERVED_STOPPED"
        ),
        "instrument_id": request.instrument_id,
        "direction": request.direction,
        "checks": {
            "database_roles": True,
            "stopped_control": True,
            "no_local_holds": True,
            "account_identity": True,
            "key_permissions": True,
            "exchange_flat": not blocked,
            "fresh_account_source": True,
            "risk_caps": None if blocked else True,
            "dedicated_credential": None,
            "financial_epoch": financial,
        },
        "observed_at": "2026-12-05T00:00:00+00:00",
        "execution_authority": False,
        "order_writes": 0,
        "micro_live_ready_awaiting_operator_arm": False,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("blocked", "include_financial", "financial"),
    [
        (False, False, None),
        (True, False, None),
        (False, True, None),
        (False, True, True),
    ],
)
async def test_authenticated_preflight_observes_exact_scope_without_opening_arm(
    monkeypatch, blocked, include_financial, financial
):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    application = subject._build_app(worker)
    headers = {"X-CTCC-Token": TOKEN}
    submitted = {
        "instrument_id": "ETH-USDT-SWAP",
        "direction": "short",
        "include_financial": include_financial,
    }
    path = "/api/live-tool/preflight"

    async def observe(_owner, request):
        assert request.model_dump() == submitted
        core.events.append("preflight_observed")
        return _preflight_observation(request, blocked=blocked, financial=financial)

    monkeypatch.setattr(subject, "_observe_preflight", observe)
    async with (
        application.router.lifespan_context(application),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application),
            base_url="http://127.0.0.1",
        ) as client,
    ):
        assert (await client.post(path, json=submitted)).status_code == 401
        invalid = await client.post(
            path, json={**submitted, "arm_phrase": "private-input"}, headers=headers
        )
        assert invalid.status_code == 422 and "private-input" not in invalid.text
        response = await client.post(path, json=submitted, headers=headers)
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        assert response.json() == _preflight_observation(
            subject.PreflightRequest(**submitted), blocked=blocked, financial=financial
        )
        status = await client.get("/api/live-tool/status", headers=headers)
        assert status.json()["micro_live_acceptance"] == "NOT_PERFORMED"
    assert worker.job is worker.session is worker.task is None
    assert core.events == [
        "runtime_open",
        "startup_inhibit",
        "runtime_closed",
        "runtime_open",
        "preflight_observed",
        "runtime_closed",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [
        {"instrument_id": "ETH-USDT-SWAP"},
        {"status": "BLOCKED"},
        {"observed_at": "2026-12-05T00:00:00"},
        {"order_writes": False},
        {"micro_live_ready_awaiting_operator_arm": True},
        {"checks": {"financial_epoch": True}},
        {"private_provider": "do-not-disclose"},
    ],
)
async def test_preflight_refuses_unbound_or_authorizing_projection(monkeypatch, change):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    await worker.initialize()

    async def observe(_owner, request):
        observation = _preflight_observation(request)
        if "checks" in change:
            observation["checks"].update(change["checks"])
            return observation
        return observation | change

    monkeypatch.setattr(subject, "_observe_preflight", observe)
    with pytest.raises(HTTPException, match="live_tool_preflight_unavailable"):
        await worker.preflight(
            subject.PreflightRequest(instrument_id="BTC-USDT-SWAP", direction="long")
        )
    assert "synthetic_submit_once" not in core.events
    assert worker.job is worker.session is None


@pytest.mark.asyncio
async def test_preflight_owns_one_check_and_cancellation_releases_worker(monkeypatch):
    core = FakeCore()
    _install(monkeypatch, core)
    worker = subject.LiveToolWorker()
    request = subject.PreflightRequest(instrument_id="BTC-USDT-SWAP", direction="long")
    with pytest.raises(HTTPException, match="live_tool_setup_unavailable"):
        await worker.preflight(request)
    await worker.initialize()
    entered = asyncio.Event()
    wait = asyncio.Event()

    async def observe(_owner, body):
        entered.set()
        await wait.wait()
        return _preflight_observation(body)

    monkeypatch.setattr(subject, "_observe_preflight", observe)
    active = asyncio.create_task(worker.preflight(request))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
            worker.start(_request())
        with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
            await worker.preflight(request)
        with pytest.raises(HTTPException, match="live_tool_operation_unavailable"):
            await worker.initialize()
        assert worker.job is worker.task is None
    finally:
        active.cancel()
        with pytest.raises(asyncio.CancelledError):
            await active
    assert core.events[-1] == "runtime_closed"
    wait.set()
    assert (await worker.preflight(request))["status"] == "OBSERVED_STOPPED"
