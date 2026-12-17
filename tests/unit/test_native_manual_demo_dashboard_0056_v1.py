"""Dashboard contracts only; no process startup, database or exchange requests."""

import base64
import hashlib
import json
import re
import shutil
import subprocess
from decimal import Decimal
from html.parser import HTMLParser
from types import SimpleNamespace
from typing import get_args

import httpx
import pytest
from fastapi import FastAPI

from app.dashboard import native_manual_demo_0056_v1 as page
from app.demo_automation.native_requests_v2 import (
    NativeDemoArmExecuteRequestV2,
    NativeDemoClearStopRequestV2,
    NativeDemoConfigureLeverageRequestV1,
    NativeDemoCounterInitializationRequestV2,
    NativeDemoNoTradeResultV1,
    NativeDemoProtectedEntryResultV1,
    NativeDemoRecoveryResultV1,
    NativeDemoStrategyV2,
)


def settings(**changes):
    return SimpleNamespace(
        **(
            {
                "okx_demo_allowed_symbol_list": ["BTC-USDT-SWAP", "ETH-USDT-SWAP"],
                "okx_demo_max_leverage": 20,
                "okx_demo_max_order_size_contracts": Decimal(1),
                "okx_demo_allow_order_writes": True,
                "okx_demo_auto_execution": True,
                "okx_ws_enabled": True,
                "api_token_value": "never-render-private-runtime-token-00000",
                "okx_demo_api_secret": "never-render-exchange-secret",
            }
            | changes
        )
    )


def rendered(config=None):
    response = page.render_manual_demo_dashboard_0056_v1(config or settings())
    body = response.body.decode("utf-8")
    script = re.search(r"<script>(.*?)</script>", body, re.DOTALL)[1]
    style = re.search(r"<style>(.*?)</style>", body, re.DOTALL)[1]
    data = json.loads(re.search(r"const config = (\{[^\n]+\});", script)[1])
    return response, body, script, style, data


class Controls(HTMLParser):
    def __init__(self):
        super().__init__()
        self.inputs = {}
        self.ids = []

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if "id" in values:
            self.ids.append(values["id"])
        if tag == "input":
            self.inputs[values["id"]] = values


def test_html_is_local_unknown_and_contains_no_private_setting_values():
    response, body, script, _, config = rendered()
    assert response.status_code == 200
    assert 'lang="zh-Hant"' in body
    assert "<h1>Demo 手動控制</h1>" in body
    assert body.count(">未知</strong>") == 4
    assert "never-render" not in body
    assert "https://" not in body
    assert not re.search(r"\b(src|href|onclick|onsubmit)=", body)
    assert not re.search(
        r"localStorage|sessionStorage|indexedDB|document\.cookie|sendBeacon|setInterval|innerHTML",
        script,
    )
    assert config["symbols"] == ["BTC-USDT-SWAP", "ETH-USDT-SWAP"]
    assert config["strategies"] == list(get_args(NativeDemoStrategyV2))
    assert config["leverage"] == [3, 5, 8, 10, 20]
    parsed = Controls()
    parsed.feed(body)
    assert len(parsed.ids) == len(set(parsed.ids))
    assert parsed.inputs["token"]["type"] == "password"
    assert all("value" not in attrs for attrs in parsed.inputs.values())
    assert all(attrs.get("autocomplete") == "off" for attrs in parsed.inputs.values())


def test_csp_hashes_exact_inline_source_and_forbids_external_resources():
    response, _, script, style, _ = rendered()

    def digest(text):
        return base64.b64encode(hashlib.sha256(text.encode("utf-8")).digest()).decode()

    csp = response.headers["content-security-policy"]
    assert f"script-src 'sha256-{digest(script)}'" in csp
    assert f"style-src 'sha256-{digest(style)}'" in csp
    for directive in (
        "default-src 'none'",
        "connect-src 'self'",
        "base-uri 'none'",
        "form-action 'none'",
        "frame-ancestors 'none'",
    ):
        assert directive in csp
    assert "unsafe-inline" not in csp
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["referrer-policy"] == "no-referrer"
    assert response.headers["x-content-type-options"] == "nosniff"


def test_actual62_dashboard_contains_only_stopped_observation_controls():
    response = page.render_manual_demo_dashboard_0056_v1(
        settings(), observation_only=True
    )
    body = response.body.decode("utf-8")
    script = re.search(r"<script>(.*?)</script>", body, re.DOTALL)[1]
    parsed = Controls()
    parsed.feed(body)
    assert "<h1>Demo 停止狀態</h1>" in body
    assert set(parsed.ids) == {
        "armState",
        "exposure",
        "exposureMessage",
        "exposureResult",
        "forget",
        "history",
        "lockState",
        "recoveredState",
        "refresh",
        "result",
        "resultMessage",
        "statusDetail",
        "statusMessage",
        "stopState",
        "token",
    }
    assert set(parsed.inputs) == {"token"}
    assert "never-render" not in body
    assert set(re.findall(r"/api/demo-automation/[a-z?=0-9/-]+", script)) == {
        "/api/demo-automation/status",
        "/api/demo-automation/history?limit=20",
        "/api/demo-automation/native/current-reconciliation",
    }
    assert "'POST'" not in script
    digest = base64.b64encode(hashlib.sha256(script.encode("utf-8")).digest()).decode()
    assert (
        f"script-src 'sha256-{digest}'" in response.headers["content-security-policy"]
    )


def test_stopped_dashboard_renders_only_closed_refusal_messages():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is unavailable for the browser-script regression")
    response = page.render_manual_demo_dashboard_0056_v1(
        settings(), observation_only=True
    )
    script = re.search(r"<script>(.*?)</script>", response.body.decode(), re.DOTALL)[1]
    probe = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const script = require('node:fs').readFileSync(0, 'utf8');
const controls = new Map();
function get(id) {
  if (!controls.has(id)) {
    controls.set(id, {
      value: '', events: {},
      addEventListener(name, listener) { this.events[name] = listener; }
    });
  }
  return controls.get(id);
}
let status, reason;
vm.runInNewContext(script, {
  document: {getElementById: get},
  fetch: async (path, options) => {
    assert.equal(path, '/api/demo-automation/native/current-reconciliation');
    assert.equal(options.method, 'GET');
    return {
      ok: false, status,
      headers: {get: name => name === 'X-CTCC-Reconciliation-Reason' ? reason : null}
    };
  }
});
async function check(code, header, expected) {
  status = code;
  reason = header;
  get('exposure').events.click();
  await new Promise(setImmediate);
  assert.equal(get('exposureMessage').textContent, expected);
  assert.equal(get('exposureResult').textContent, '');
}
(async () => {
  get('token').value = 't'.repeat(32);
  get('token').events.input();
  await check(409, 'local_state_changed', '核對期間本機狀態已變更，本次結果無效。');
  await check(409, 'exchange_inventory_unconfirmed', '無法確認本次交易所曝險資料完整且仍有效。');
  await check(409, 'private-diagnostic-sentinel', '本次無法確認交易所曝險。');
  await check(409, null, '本次無法確認交易所曝險。');
  await check(401, 'busy', '無法確認本機讀取結果。請檢查服務與操作權杖。');
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
    result = subprocess.run(
        [node, "-e", probe],
        input=script,
        text=True,
        encoding="utf-8",
        timeout=10,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_browser_payload_constants_validate_with_original_request_models():
    _, _, _, _, config = rendered()
    order = {
        "instrument_id": config["symbols"][0],
        "strategy": config["strategies"][0],
        "contracts": "1",
    }
    arm = NativeDemoArmExecuteRequestV2(
        **order,
        leverage=3,
        arm_confirmation=config["phrases"]["arm"],
        execute_confirmation=config["phrases"]["execute"],
    )
    assert arm.model_dump()["contracts"] == "1"
    assert NativeDemoClearStopRequestV2(confirmation=config["phrases"]["clear"])
    assert NativeDemoCounterInitializationRequestV2(
        confirmation=config["phrases"]["counter"]
    )
    for ceiling in config["leverage"]:
        assert (
            NativeDemoConfigureLeverageRequestV1(
                **order,
                leverage_ceiling=ceiling,
                confirmation=config["phrases"]["leverage"],
            ).leverage_ceiling
            == ceiling
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"okx_demo_allowed_symbol_list": []},
        {"okx_demo_allowed_symbol_list": ["BTC-USDT-SWAP"] * 2},
        {"okx_demo_allowed_symbol_list": ["<script>alert(1)</script>"]},
        {"okx_demo_allowed_symbol_list": ["UNREVIEWED-USDT-SWAP"]},
        {"okx_demo_max_leverage": True},
        {"okx_demo_max_leverage": 0},
        {"okx_demo_max_order_size_contracts": Decimal("NaN")},
        {"okx_demo_max_order_size_contracts": Decimal(0)},
        {"okx_demo_max_order_size_contracts": Decimal("1e-21")},
        {"okx_demo_allow_order_writes": 1},
    ],
)
def test_invalid_page_configuration_refuses_without_fallback(changes):
    with pytest.raises(ValueError, match="configuration_refused"):
        rendered(settings(**changes))


def test_configured_caps_are_present_and_do_not_enable_higher_leverage():
    _, body, script, _, config = rendered(
        settings(
            okx_demo_max_leverage=5, okx_demo_max_order_size_contracts=Decimal("0.01")
        )
    )
    assert 'value="20" disabled' in body
    assert config["max_contracts"] == "0.01"
    assert config["max_leverage"] == 5
    assert "BigInt" in script
    _, body, _, _, config = rendered(settings(okx_ws_enabled=False))
    assert config["execution_enabled"] is False
    assert "未開啟完整交易開關" in body


def test_synthetic_cli_reads_only_explicit_arguments_and_refuses_clobber(
    monkeypatch, tmp_path
):
    from scripts import render_native_manual_demo_dashboard as renderer

    def forbidden():
        raise AssertionError("Runtime settings must not be loaded")

    target = tmp_path / "synthetic.html"
    monkeypatch.setattr(page, "get_settings", forbidden)
    monkeypatch.setenv("API_TOKEN", "never-read-environment-token-000000")
    monkeypatch.setattr(
        "sys.argv",
        [
            "render",
            "--symbol",
            "BTC-USDT-SWAP",
            "--max-leverage",
            "20",
            "--max-contracts",
            "1",
            "--execution-enabled",
            "--output",
            str(target),
        ],
    )
    renderer.main()
    original = target.read_bytes()
    assert b"never-read" not in original
    metadata = json.loads(target.with_name(target.name + ".headers.json").read_text())
    assert metadata["runtime_settings_loaded"] is False
    assert metadata["synthetic_configuration"] is True
    assert metadata["html_sha256"] == hashlib.sha256(original).hexdigest()
    with pytest.raises(SystemExit):
        renderer.main()
    assert target.read_bytes() == original


@pytest.mark.asyncio
@pytest.mark.parametrize("ready", [True, False])
async def test_asgi_dashboard_is_guarded_by_actual_startup_flag(monkeypatch, ready):
    from app.api import native_manual_demo_http_0056_v1 as http

    monkeypatch.setattr(page, "get_settings", settings)
    instance = FastAPI()
    instance.include_router(http.router)
    instance.state.native_manual_demo_recovery_confirmed = ready
    instance.state.native_manual_demo_database_head = "0056" if ready else None
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=instance), base_url="http://test"
    ) as client:
        for path in ("/", "/dashboard"):
            response = await client.get(path)
            if ready:
                assert response.status_code == 200
                assert "Demo 手動控制" in response.text
                assert response.headers["cache-control"] == "no-store"
            else:
                assert response.status_code == 503
                assert (
                    response.json()["detail"]
                    == "native_manual_demo_recovery_unconfirmed"
                )


def test_g12_browser_refresh_and_token_clear_drop_stale_report_locators():
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is unavailable for the browser-script regression")
    response = page.render_manual_demo_dashboard_0056_v1(
        settings(), g12_evidence_enabled=True
    )
    script = re.search(r"<script>(.*?)</script>", response.body.decode(), re.DOTALL)[1]
    probe = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const script = require('node:fs').readFileSync(0, 'utf8');
const controls = new Map();
const control = () => ({
  value: '', disabled: false, events: {},
  addEventListener(name, listener) { this.events[name] = listener; },
  replaceChildren(...children) { this.children = children; this.value = children[0]?.value ?? ''; }
});
function get(id) {
  if (!controls.has(id)) controls.set(id, control());
  return controls.get(id);
}
const token = 't'.repeat(32);
const reportA = 'a'.repeat(32);
const reportB = 'b'.repeat(32);
const attempt = 'c'.repeat(32);
const path = '/api/demo-automation/native/g12-evidence';
const calls = [];
const replies = [];
function packet(invocation, files) {
  return {
    schema_version: 'ctcc.native_g12_evidence_readout.v1',
    source_authenticity_verified: false, execution_authority: false,
    order_retry_authority: false, database_head: '0058',
    observed_at: '2026-11-20T12:00:00Z', truncated: false, entries: [{
      invocation_id: invocation, report_id: 'g12-synthetic-report',
      instrument_id: 'BTC-USDT-SWAP', direction: 'long',
      claimed_at: '2026-11-20T11:00:00Z', published_at: '2026-11-20T11:00:01Z',
      db_recorded_at: '2026-11-20T11:00:02Z',
      publication_sha256: 'd'.repeat(64), report_sha256: 'e'.repeat(64), files
    }]
  };
}
vm.runInNewContext(script, {
  document: {getElementById: get, createElement: control},
  fetch: async (url, options) => {
    calls.push({url, method: options.method, token: options.headers['X-CTCC-Token']});
    return {
      ok: true,
      headers: {get: () => 'application/json'},
      text: async () => JSON.stringify(await replies.shift())
    };
  }
});
async function load(report) {
  assert.equal(get('loadG12').disabled, false);
  replies.push(report);
  await get('loadG12').events.click();
}
function chooseAttempt() {
  get('g12Attempt').value = attempt;
  get('g12Attempt').events.input();
  assert.equal(get('verifyG12').disabled, false);
}
(async () => {
  assert.equal(get('loadG12').disabled, true);
  get('token').value = token;
  get('token').events.input();
  await load(packet(reportA, 'NOT_READ'));
  assert.equal(get('g12Selection').value, reportA);
  chooseAttempt();
  replies.push(packet(reportA, 'VERIFIED'));
  await get('verifyG12').events.click();
  assert.equal(JSON.parse(get('g12Result').textContent).files, 'VERIFIED');

  await load(packet(reportB, 'NOT_READ'));
  assert.equal(get('g12Selection').value, reportB);
  assert.equal(get('g12Attempt').value, '');
  assert.equal(get('g12Result').textContent, '');
  assert.equal(get('verifyG12').disabled, true);

  chooseAttempt();
  let finish;
  replies.push(new Promise(resolve => { finish = resolve; }));
  const pending = get('verifyG12').events.click();
  get('forget').events.click();
  finish(packet(reportB, 'VERIFIED'));
  await pending;
  assert.equal(get('g12Selection').value, '');
  assert.equal(get('g12Attempt').value, '');
  assert.equal(get('g12Result').textContent, '');
  assert.equal(get('loadG12').disabled, true);
  assert.equal(get('verifyG12').disabled, true);
  assert.deepEqual(calls, [
    {url: path, method: 'GET', token},
    {url: path + '?invocation_id=' + reportA + '&attempt_id=' + attempt, method: 'GET', token},
    {url: path, method: 'GET', token},
    {url: path + '?invocation_id=' + reportB + '&attempt_id=' + attempt, method: 'GET', token}
  ]);
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
    result = subprocess.run(
        [node, "-e", probe],
        input=script,
        text=True,
        encoding="utf-8",
        timeout=10,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


_PROTECTED_HOLD_DOM_PROBE = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const {script, config, held, historical, matched} = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const controls = new Map();
const control = () => ({
  value: '', disabled: false, hidden: true, events: {},
  addEventListener(name, listener) { this.events[name] = listener; },
  replaceChildren(...children) { this.children = children; this.value = children[0]?.value ?? ''; }
});
function get(id) {
  if (!controls.has(id)) controls.set(id, control());
  return controls.get(id);
}
const root = '/api/demo-automation';
const journalRoute = root + '/native/journal?limit=100&version=2';
const statusRoute = root + '/status';
const reconcileRoute = root + '/native/reconcile';
const replies = [];
const calls = [];
vm.runInNewContext(script, {
  document: {getElementById: get, createElement: control},
  fetch: async (path, options) => {
    calls.push({path, method: options.method, body: options.body && JSON.parse(options.body)});
    const [expected, answer] = replies.shift();
    assert.equal(path, expected);
    return {
      ok: true,
      headers: {get: () => 'application/json'},
      text: async () => JSON.stringify(await answer)
    };
  }
});
function click(id, path, reply) {
  assert.equal(get(id).disabled, false, id);
  replies.push([path, reply]);
  return get(id).events.click();
}
function defer() {
  let resolve;
  const promise = new Promise(accept => { resolve = accept; });
  return {promise, resolve};
}
function chooseReservation(id) {
  const select = get('journalSelection');
  assert.equal(select.disabled, false);
  assert.ok(select.children.some(option => option.value === id));
  select.value = id;
  select.events.change();
}
const status = {recovered: true, armed: false, emergency_stop: false, locked: false};
const journal = {
  schema_version: 'ctcc.native_journal_readout.v2',
  database_head: '0058',
  account_binding_sha256: 'd'.repeat(64),
  execution_authority: false,
  order_retry_authority: false,
  account_complete: false,
  entries: [{
    reservation_id: historical.reservation_id,
    instrument_id: config.symbols[0],
    direction: 'long',
    local_state: 'reconciled_flat',
    protection_status: 'NOT_RECHECKED'
  }],
  pending_leverage_configurations: [],
  total_native: 1, unresolved_native: 0, unresolved_other: 0, truncated: false, limit: 100
};
function assertPositiveBlocked() {
  for (const id of ['clearStop', 'initializeCounter', 'configureLeverage', 'armExecute', 'entryHold']) {
    assert.equal(get(id).disabled, true, id);
  }
}
function assertBlocked() {
  assertPositiveBlocked();
  assert.equal(get('stop').disabled, false);
  assert.equal(get('emergencyStop').disabled, false);
  assert.equal(get('uncertain').hidden, true);
}
(async () => {
  get('token').value = 't'.repeat(31) + '1';
  get('token').events.input();
  await click('refresh', statusRoute, status);
  const pendingConfiguration = {
    ...journal,
    unresolved_other: 1,
    pending_leverage_configurations: [{intent_id:'c'.repeat(64), instrument_id:config.symbols[0], phase:'attempted'}]
  };
  await click('loadJournal', journalRoute, pendingConfiguration);
  assertBlocked();
  assert.ok(get('journalMessage').textContent.includes('槓桿設定'));
  assert.equal(get('configurationJournal').hidden, false);
  assert.equal(get('configurationJournalId').textContent, 'c'.repeat(64));
  assert.equal(get('reservation').value, '');
  const stale = defer();
  const staleRead = click('loadJournal', journalRoute, stale.promise);
  get('token').value = 't'.repeat(31) + '2';
  get('token').events.input();
  stale.resolve(pendingConfiguration);
  await staleRead;
  assert.equal(get('configurationJournal').hidden, true);
  assert.equal(get('configurationJournalId').textContent, '');
  await click('refresh', statusRoute, status);
  assertBlocked();
  await click('loadJournal', journalRoute, journal);

  chooseReservation(historical.reservation_id);
  assert.equal(get('reservation').value, historical.reservation_id);
  assert.equal(get('reconcile').disabled, false);
  chooseReservation('');
  assert.equal(get('reservation').value, '');
  assert.equal(get('reconcile').disabled, true);

  chooseReservation(historical.reservation_id);
  const superseded = defer();
  const olderJournal = click('loadJournal', journalRoute, superseded.promise);
  assert.equal(get('journalSelection').value, '');
  assert.equal(get('reservation').value, '');
  assert.equal(get('reconcile').disabled, true);
  await click('loadJournal', journalRoute, journal);
  chooseReservation(historical.reservation_id);
  superseded.resolve({...journal, entries: [], total_native: 0});
  await olderJournal;
  assert.equal(get('journalSelection').value, historical.reservation_id);
  assert.equal(get('reservation').value, historical.reservation_id);

  const oldCredentials = defer();
  const oldCredentialsRead = click('loadJournal', journalRoute, oldCredentials.promise);
  get('token').value = 't'.repeat(31) + '3';
  get('token').events.input();
  oldCredentials.resolve(journal);
  await oldCredentialsRead;
  assert.deepEqual(get('journalSelection').children.map(option => option.value), ['']);
  assert.equal(get('reservation').value, '');
  assert.equal(get('reconcile').disabled, true);
  await click('refresh', statusRoute, status);
  await click('loadJournal', journalRoute, journal);

  chooseReservation(historical.reservation_id);
  get('reservation').value = historical.reservation_id;
  get('reservation').events.input();
  assert.equal(get('journalSelection').value, '');
  await click('loadJournal', journalRoute, {...journal, entries: [], total_native: 0});
  assert.equal(get('reservation').value, historical.reservation_id);
  assert.equal(get('reconcile').disabled, false);
  get('token').value = 't'.repeat(31) + '4';
  get('token').events.input();
  assert.equal(get('reservation').value, historical.reservation_id);
  get('reservation').value = '';
  get('reservation').events.input();
  await click('refresh', statusRoute, status);
  await click('loadJournal', journalRoute, journal);

  get('instrument').value = config.symbols[0];
  get('strategy').value = config.strategies[0];
  get('contracts').value = '1';
  get('leverage').value = '3';
  get('armPhrase').value = config.phrases.arm;
  get('executePhrase').value = config.phrases.execute;
  get('holdPhrase').value = config.phrases.hold;
  const pendingEntry = defer();
  const entry = click('entryHold', root + '/native/entry-hold', pendingEntry.promise);
  assertBlocked();
  pendingEntry.resolve(held);
  await entry;
  assert.equal(get('reservation').value, held.reservation_id);
  assertBlocked();
  await click('loadJournal', journalRoute, journal);
  assert.equal(get('reservation').value, held.reservation_id);

  chooseReservation(historical.reservation_id);
  await click('reconcile', reconcileRoute, historical);
  assert.deepEqual(calls.at(-1).body, {reservation_id: historical.reservation_id});
  await click('refresh', statusRoute, status);
  await click('loadJournal', journalRoute, journal);
  assertBlocked();
  assert.ok(get('resultMessage').textContent.includes(held.reservation_id));

  get('reservation').value = held.reservation_id;
  get('reservation').events.input();
  await click('reconcile', reconcileRoute, {...matched, fresh_resource_cleanup_confirmed: false});
  assert.deepEqual(calls.at(-1).body, {reservation_id: held.reservation_id});
  await click('refresh', statusRoute, status);
  await click('loadJournal', journalRoute, journal);
  assertBlocked();

  const priorStatus = defer();
  const priorJournal = defer();
  const statusRead = click('refresh', statusRoute, priorStatus.promise);
  const journalRead = click('loadJournal', journalRoute, priorJournal.promise);
  await click('reconcile', reconcileRoute, matched);
  priorStatus.resolve(status);
  priorJournal.resolve(journal);
  await Promise.all([statusRead, journalRead]);
  assertBlocked();
  assert.equal(get('recoveredState').textContent, '未知');
  await click('refresh', statusRoute, status);
  assertBlocked();
  await click('loadJournal', journalRoute, journal);
  assert.equal(get('entryHold').disabled, false);
  assert.equal(get('armExecute').disabled, false);

  for (const emergency of [false, true]) {
    const before = defer();
    const during = defer();
    const stopping = defer();
    const earlyRead = click('refresh', statusRoute, before.promise);
    if (emergency) get('emergencyPhrase').value = config.phrases.emergency;
    const safety = click(
      emergency ? 'emergencyStop' : 'stop',
      root + (emergency ? '/emergency-stop' : '/stop'),
      stopping.promise
    );
    const overlappingRead = click('refresh', statusRoute, during.promise);
    assertPositiveBlocked();
    assert.equal(get('armState').textContent, '未知');
    assert.equal(get('stop').disabled, true);
    assert.equal(get('emergencyStop').disabled, true);
    const countBeforeBlockedAction = calls.length;
    get('clearPhrase').value = config.phrases.clear;
    await get('clearStop').events.click();
    assert.equal(calls.length, countBeforeBlockedAction);
    assert.equal(get('clearPhrase').value, config.phrases.clear);

    stopping.resolve({...status, emergency_stop: emergency, locked: emergency});
    await safety;
    before.resolve(emergency ? status : {...status, armed: true});
    during.resolve(emergency ? status : {...status, armed: true});
    await Promise.all([earlyRead, overlappingRead]);
    assert.equal(get('armState').textContent, '未 Arm');
    assert.equal(get('stopState').textContent, emergency ? '已停止' : '未觸發');
    assert.equal(get('entryHold').disabled, emergency);
    assert.equal(get('armExecute').disabled, emergency);
    assert.equal(get('stop').disabled, false);
    assert.equal(get('emergencyStop').disabled, false);
  }
  assert.equal(replies.length, 0);
  assert.equal(calls.filter(call => call.path === root + '/native/entry-hold').length, 1);
})().catch(error => { console.error(error); process.exitCode = 1; });
"""


def test_protected_hold_reconcile_is_bound_to_original_reservation_and_fresh_reads():
    _, _, script, _, config = rendered()
    hold = NativeDemoProtectedEntryResultV1(
        invocation_id="synthetic-entry",
        reservation_id="a" * 64,
        hold_outcome_id="e" * 64,
        cleanup_outcome_id="f" * 64,
    )
    historical = NativeDemoRecoveryResultV1(
        invocation_id="synthetic-recovery",
        reservation_id="b" * 64,
        classification="original_oco_full_exit_flat_previously_reconciled",
        outcome_id="c" * 64,
        receipt_sha256="d" * 64,
        risk_hold_retained=False,
        fresh_resource_cleanup_confirmed=True,
    )
    matched = historical.model_copy(
        update={
            "reservation_id": hold.reservation_id,
            "classification": "original_oco_full_exit_flat",
        }
    )
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is unavailable for the browser-script regression")
    result = subprocess.run(
        [node, "-e", _PROTECTED_HOLD_DOM_PROBE],
        input=json.dumps(
            {
                "script": script,
                "config": config,
                "held": hold.model_dump(),
                "historical": historical.model_dump(),
                "matched": matched.model_dump(),
            }
        ),
        text=True,
        encoding="utf-8",
        timeout=10,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


_NO_TRADE_DOM_PROBE = r"""
const assert = require('node:assert/strict');
const vm = require('node:vm');
const {script, config, armResult, holdResult, badResult, badAction} = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const controls = new Map();
const control = () => ({
  value:'', disabled:false, hidden:true, events:{},
  addEventListener(name, listener) { this.events[name] = listener; },
  replaceChildren(...children) { this.children = children; }
});
function get(id) {
  if (!controls.has(id)) controls.set(id, control());
  return controls.get(id);
}
const root = '/api/demo-automation';
const statusRoute = root + '/status';
const journalRoute = root + '/native/journal?limit=100&version=2';
const calls = [];
const replies = [];
vm.runInNewContext(script, {
  document: {getElementById: get, createElement: control},
  fetch: async (path, options) => {
    calls.push({path, method:options.method});
    const [expected, answer] = replies.shift();
    assert.equal(path, expected);
    return {ok:true, headers:{get:() => 'application/json'}, text:async () => JSON.stringify(answer)};
  }
});
function click(id, ...responses) {
  assert.equal(get(id).disabled, false, id);
  replies.push(...responses);
  return get(id).events.click();
}
const status = {recovered:true, armed:false, emergency_stop:false, locked:false};
const journal = {
  schema_version:'ctcc.native_journal_readout.v2', database_head:'0058',
  account_binding_sha256:'d'.repeat(64), execution_authority:false,
  order_retry_authority:false, account_complete:false, entries:[],
  pending_leverage_configurations:[], total_native:0, unresolved_native:0,
  unresolved_other:0, truncated:false, limit:100
};
function orderPhrases(holding) {
  get('instrument').value = config.symbols[0];
  get('strategy').value = config.strategies[0];
  get('contracts').value = '1';
  get('leverage').value = '3';
  get('armPhrase').value = config.phrases.arm;
  get('executePhrase').value = config.phrases.execute;
  if (holding) get('holdPhrase').value = config.phrases.hold;
}
(async () => {
  get('token').value = 't'.repeat(32);
  get('token').events.input();
  await click('refresh', [statusRoute,status]);
  await click('loadJournal', [journalRoute,journal]);
  orderPhrases(false);
  await click('armExecute', [root+'/native/arm-execute',armResult], [statusRoute,status], [journalRoute,journal]);
  assert.equal(get('uncertain').hidden, true);
  assert.equal(get('armPhrase').value, '');
  assert.equal(get('executePhrase').value, '');
  assert.equal(get('armExecute').disabled, false);
  assert.ok(get('resultMessage').textContent.includes('沒有風險預留或送單'));
  assert.ok(get('journalMessage').textContent.includes('待對帳 0 筆'));
  assert.equal(get('recoveredState').textContent, '已恢復');
  orderPhrases(true);
  await click('entryHold', [root+'/native/entry-hold',holdResult], [statusRoute,status], [journalRoute,journal]);
  assert.equal(get('uncertain').hidden, true);
  assert.equal(get('armPhrase').value, '');
  assert.equal(get('executePhrase').value, '');
  assert.equal(get('holdPhrase').value, '');
  assert.equal(get('entryHold').disabled, false);
  assert.ok(get('resultMessage').textContent.includes('沒有風險預留或送單'));
  assert.ok(get('resultMessage').textContent.includes('G12 後複查判定取消'));
  const badButton = badAction === 'entry-hold' ? 'entryHold' : 'armExecute';
  orderPhrases(badAction === 'entry-hold');
  await click(badButton, [root+'/native/'+badAction,badResult]);
  assert.equal(get('uncertain').hidden, false);
  assert.equal(get(badButton).disabled, true);
  assert.equal(calls.filter(item => item.method === 'POST').length, 3);
  assert.equal(replies.length, 0);
})().catch(error => { console.error(error); process.exitCode = 1; });
"""


@pytest.mark.parametrize("bad_case", ["invalid_disarm", "invalid_recheck_decision"])
def test_browser_accepts_only_exact_preledger_no_trade_and_refreshes_reads(bad_case):
    _, _, script, _, config = rendered()
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is unavailable for the browser-script regression")
    arm = NativeDemoNoTradeResultV1(
        invocation_id="a" * 32, action="arm_execute", decision="WAIT"
    )
    hold = NativeDemoNoTradeResultV1(
        invocation_id="b" * 32,
        action="entry_hold",
        classification="postpublication_recheck_rejected",
        decision="CANCEL",
    )
    bad_action, bad_result = (
        ("arm-execute", {**arm.model_dump(), "disarm_confirmed": False})
        if bad_case == "invalid_disarm"
        else ("entry-hold", {**hold.model_dump(), "decision": "WAIT"})
    )
    result = subprocess.run(
        [node, "-e", _NO_TRADE_DOM_PROBE],
        input=json.dumps(
            {
                "script": script,
                "config": config,
                "armResult": arm.model_dump(),
                "holdResult": hold.model_dump(),
                "badResult": bad_result,
                "badAction": bad_action,
            }
        ),
        text=True,
        encoding="utf-8",
        timeout=10,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
