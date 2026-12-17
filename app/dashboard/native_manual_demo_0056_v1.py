"""Local manual Demo controls; no browser state can grant execution authority."""

import base64
import hashlib
import html
import json
import re
from decimal import Decimal
from typing import get_args

from fastapi import HTTPException, Request
from fastapi.responses import HTMLResponse

from app.config.settings import get_settings
from app.demo_automation.native_requests_v2 import (
    CONFIGURE_LEVERAGE_CONFIRMATION_V1,
    PROTECTED_ENTRY_CONFIRMATION_V1,
    NativeDemoStrategyV2,
)
from app.domain.demo_automation import ARM_PHRASE, EMERGENCY_STOP_PHRASE, EXECUTE_PHRASE
from app.exchange.okx.symbols import REVIEWED_DEMO_INSTRUMENT_IDS
from app.trade_qualification.demo_control_clear_v2 import CLEAR_CONFIRMATION_V2
from app.trade_qualification.demo_policy_counter_initialization_v1 import (
    COUNTER_CONFIRMATION_V1,
)

_STRATEGY_LABELS = (
    "趨勢回調",
    "突破延續",
    "流動性掃蕩反轉",
    "FVG 回補",
    "訂單區回測",
    "區間反轉",
    "結構反轉",
    "波動擴張",
)
_LEVERAGE = (3, 5, 8, 10, 20)

_STYLE = """
:root{color-scheme:light;font-family:system-ui,"Microsoft JhengHei",sans-serif;color:#152c36;background:#eef3f4}
*{box-sizing:border-box}body{margin:0}main{max-width:1080px;margin:auto;padding:32px 22px 60px}
header{display:flex;justify-content:space-between;gap:20px;align-items:start}h1{font-size:30px;margin:8px 0}h2{font-size:19px;margin:0 0 16px}p{line-height:1.65}small,.muted{color:#5a6d75}
.eyebrow{font-size:12px;letter-spacing:.1em;font-weight:700;color:#087d72}.pill{border:1px solid #b6c9cc;border-radius:999px;padding:6px 12px;white-space:nowrap;font-size:13px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:18px}.card{background:white;border:1px solid #d4e0e2;border-radius:15px;padding:24px;margin-top:18px;box-shadow:0 3px 14px #193b4110}.wide{grid-column:1/-1}
.fields{display:grid;grid-template-columns:1fr 1fr;gap:14px}label{display:block;font-size:14px;font-weight:600;margin-bottom:14px}input,select{display:block;width:100%;padding:11px 12px;margin-top:7px;border:1px solid #b6c9cc;border-radius:8px;background:#fff;color:#152c36;font:inherit;font-weight:400}
input:focus,select:focus,button:focus-visible{outline:3px solid #88cfc6;outline-offset:2px}button{border:0;border-radius:8px;padding:11px 15px;font:inherit;font-size:14px;font-weight:650;background:#087d72;color:white;cursor:pointer}button:disabled{opacity:.45;cursor:not-allowed}.secondary{background:#e7eff0;color:#28474f}.danger{background:#ad2e36}.row{display:flex;gap:9px;flex-wrap:wrap;align-items:center}.note{font-size:13px;color:#5a6d75}.warning{color:#8c2830;background:#fff1f1;border:1px solid #ecc4c7;border-radius:9px;padding:13px;line-height:1.6}.warning[hidden]{display:none}
code{display:block;overflow-wrap:anywhere;background:#eef4f5;padding:8px 10px;border-radius:6px;font-size:12px;margin:7px 0 10px;user-select:text}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:12px/1.6 ui-monospace,monospace;max-height:340px;overflow:auto;background:#f4f7f8;padding:12px;border-radius:8px}details{margin-top:13px}summary{cursor:pointer;font-size:13px;color:#41616b}.status-grid{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin:18px 0}.status-grid div{background:#f3f7f8;padding:13px;border-radius:9px}.status-grid span{display:block;font-size:12px;color:#5a6d75}.status-grid strong{display:block;margin-top:7px;font-size:16px}.step{color:#087d72;margin-right:8px}.separator{border-top:1px solid #e2e9eb;margin:20px 0}.safety{border-top:4px solid #ad2e36}.phrase{font-family:ui-monospace,monospace;font-size:12px}
@media(max-width:720px){main{padding:20px 14px 40px}.grid,.fields{grid-template-columns:1fr}.status-grid{grid-template-columns:1fr 1fr}header{display:block}.pill{display:inline-block;margin-top:8px}.card{padding:19px}h1{font-size:26px}}
"""

_SCRIPT = r"""
(() => {
  'use strict';
  const config = __CONFIG__;
  const el = id => document.getElementById(id);
  let status = null;
  let busy = false;
  let safetyBusy = false;
  let uncertain = false;
  let protectedReservation = null;
  let journalReservation = null;
  let journalRevision = 0;
  let statusRevision = 0;
  let journalPending = null;
  let g12Revision = 0;
  let g12Busy = false;
  const g12Id = /^[a-f0-9]{32}$/;
  const journalBlocked = () => journalPending !== 0;
  const positive = config.recovery_only ? [] : ['clearStop', 'initializeCounter', 'configureLeverage', 'armExecute', 'entryHold'];
  const token = () => el('token').value.trim();
  const exact = (id, phrase) => el(id).value === phrase;
  const ready = () => status && status.recovered === true && status.armed === false;
  function update() {
    const auth = token().length >= 32;
    for (const id of positive) el(id).disabled = !auth || !ready() || busy || safetyBusy || uncertain || protectedReservation !== null || journalBlocked();
    if (!config.recovery_only) {
      for (const id of ['armExecute', 'configureLeverage', 'entryHold']) el(id).disabled = el(id).disabled || !config.execution_enabled || status.emergency_stop !== false || status.locked !== false;
    }
    el('reconcile').disabled = !auth || busy || !/^[a-f0-9]{64}$/.test(el('reservation').value);
    el('stop').disabled = !auth || safetyBusy;
    el('emergencyStop').disabled = !auth || safetyBusy;
    el('refresh').disabled = !auth;
    el('history').disabled = !auth;
    el('loadJournal').disabled = !auth || busy;
    el('journalSelection').disabled = !auth || busy;
    if (config.g12_evidence_enabled) {
      el('loadG12').disabled = !auth || busy || g12Busy;
      el('g12Selection').disabled = el('g12Attempt').disabled = el('loadG12').disabled;
      el('verifyG12').disabled = el('loadG12').disabled || !g12Id.test(el('g12Selection').value) || !g12Id.test(el('g12Attempt').value);
    }
    el('uncertain').hidden = !uncertain;
    el('progress').textContent = busy ? '處理中，請保留此頁。停止與緊急停止仍可使用。' : '等待手動操作';
  }
  function redacted(value, secret) {
    return JSON.parse(JSON.stringify(value, (key, item) => {
      if (/token|secret|passphrase|password|api.?key|authorization/i.test(key)) return '[已隱藏]';
      return typeof item === 'string' && secret ? item.split(secret).join('[已隱藏]') : item;
    }));
  }
  function safeText(value) { return JSON.stringify(redacted(value,token()),null,2); }
  function show(target, value) { el(target).textContent = safeText(value); }
  function latch() { uncertain = true; update(); }
  function checkedStatus(value) {
    if (!value || ['recovered', 'armed', 'emergency_stop', 'locked'].some(key => typeof value[key] !== 'boolean')) throw Error('回覆格式不完整，狀態維持未知。');
    if (config.recovery_only && (!value.recovered || value.armed || !value.emergency_stop || !value.locked)) throw Error('無法確認啟動恢復與緊急停止狀態。');
    return value;
  }
  function renderStatus(value) {
    status = checkedStatus(value);
    for (const [id, key, yes, no] of [
      ['recoveredState','recovered','已恢復','尚未恢復'],
      ['armState','armed','已 Arm','未 Arm'],
      ['stopState','emergency_stop','已停止','未觸發'],
      ['lockState','locked','已鎖定','未鎖定']
    ]) el(id).textContent = status[key] ? yes : no;
    el('statusMessage').textContent = config.recovery_only ? '目前處於對帳模式。啟動恢復後維持緊急停止。' : '已讀取本機狀態；每次執行仍需完整來源、風控與保護驗證。';
    show('statusDetail', value);
    update();
  }
  function forgetStatus() {
    statusRevision++;
    status = null;
    for (const id of ['recoveredState','armState','stopState','lockState']) el(id).textContent = '未知';
    el('statusMessage').textContent = '尚未讀取狀態。';
    el('statusDetail').textContent = '';
    update();
  }
  async function request(path, method = 'GET', body) {
    const auth = token();
    if (auth.length < 32) throw Error('請先輸入本機 CTCC 操作權杖。');
    const options = {method, headers:{'X-CTCC-Token':auth, 'Accept':'application/json'}, credentials:'omit', redirect:'error', mode:'same-origin', cache:'no-store', referrerPolicy:'no-referrer'};
    if (body !== undefined) { options.headers['Content-Type'] = 'application/json'; options.body = JSON.stringify(body); }
    let response;
    try { response = await fetch(path, options); }
    catch (_) { if (method === 'POST') latch(); throw Error(method === 'POST' ? '連線中斷，結果不確定。已鎖定新增曝險；請停止並對帳，請勿重送。' : '無法讀取狀態，請檢查本機服務。'); }
    if (!response.ok) {
      if (method === 'POST' && ![401, 403, 422, 423].includes(response.status)) latch();
      throw Error([401,403].includes(response.status) ? '權杖未通過驗證，請重新輸入。' : '伺服器拒絕或無法確認此操作（HTTP ' + response.status + '）。請查看紀錄並對帳，請勿自動重送。');
    }
    try {
      const contentType = response.headers.get('content-type') || '';
      if (!contentType.toLowerCase().includes('application/json')) throw Error();
      const raw = await response.text();
      if (raw.length > 131072) throw Error();
      const value = JSON.parse(raw);
      if (!value || typeof value !== 'object') throw Error();
      return redacted(value,auth);
    } catch (_) { if (method === 'POST') latch(); throw Error('回覆格式無法確認。新增曝險維持鎖定，請對帳。'); }
  }
  function renderJournal(value) {
    const states = {reserved:'已預留，尚待核對',consumed:'已建立送出意圖',uncertain:'持倉或結果待核對',reconciled_flat:'本機已完成平倉對帳'};
    const expectedHeads = config.recovery_only ? ['0059'] : ['0056','0057','0058'];
    if (!value || value.schema_version !== 'ctcc.native_journal_readout.v2' || !expectedHeads.includes(value.database_head) || !/^[a-f0-9]{64}$/.test(value.account_binding_sha256) || value.execution_authority !== false || value.order_retry_authority !== false || value.account_complete !== false || !Array.isArray(value.entries) || !Number.isInteger(value.limit) || value.limit < 1 || value.limit > 100 || ![value.total_native,value.unresolved_native,value.unresolved_other].every(n => Number.isSafeInteger(n) && n >= 0) || value.unresolved_native > value.total_native || value.entries.length !== Math.min(value.limit,value.total_native) || value.truncated !== (value.total_native > value.limit)) throw Error('本機紀錄回覆不完整，待處理狀態維持未知。');
    const phases = {prepared:'意圖已保存',attempted:'送出嘗試已保存',verified:'回應已核對，待結案',unknown:'交易所結果不確定'};
    const pending = value.pending_leverage_configurations;
    if (!Array.isArray(pending) || pending.length > 1 || pending.length > value.unresolved_other) throw Error('槓桿設定紀錄不完整，請保持停止。');
    const configuration = pending[0];
    if (pending.length && (!configuration || !/^[a-f0-9]{64}$/.test(configuration.intent_id) || !/^[A-Z0-9]{1,16}-USDT-SWAP$/.test(configuration.instrument_id) || !Object.hasOwn(phases,configuration.phase))) throw Error('槓桿設定紀錄無法核對，請保持停止。');
    const seen = new Set();
    const options = [];
    const placeholder = document.createElement('option'); placeholder.value = ''; placeholder.textContent = '請選擇要對帳的交易'; options.push(placeholder);
    for (const row of value.entries) {
      if (!row || !/^[a-f0-9]{64}$/.test(row.reservation_id) || seen.has(row.reservation_id) || !/^[A-Z0-9]{1,16}-USDT-SWAP$/.test(row.instrument_id) || !['long','short'].includes(row.direction) || !Object.hasOwn(states,row.local_state) || row.protection_status !== 'NOT_RECHECKED') throw Error('本機紀錄無法核對，請保持停止。');
      seen.add(row.reservation_id);
      const option = document.createElement('option'); option.value = row.reservation_id;
      option.textContent = row.instrument_id + '｜' + (row.direction === 'long' ? '多' : '空') + '｜' + states[row.local_state] + '｜' + row.reservation_id.slice(0,12);
      options.push(option);
    }
    clearJournalReservation();
    el('journalSelection').replaceChildren(...options);
    el('configurationJournal').hidden = !configuration;
    el('configurationJournalState').textContent = configuration ? configuration.instrument_id + '｜' + phases[configuration.phase] : '';
    el('configurationJournalId').textContent = configuration ? configuration.intent_id : '';
    journalPending = value.unresolved_native + value.unresolved_other;
    el('journalMessage').textContent = '本機待對帳 ' + journalPending + ' 筆。' + (value.unresolved_other ? '另含其他本機待處理紀錄，可能是舊流程或槓桿設定。請保留停止。' : '') + (value.truncated ? '目前顯示最新 ' + value.limit + ' 筆，待處理紀錄優先。' : '') + ' 保護與交易所持倉須另按對帳確認。';
    update();
  }
  function clearJournalReservation() {
    const reservation = el('reservation');
    if (reservation.value === journalReservation) reservation.value = '';
    journalReservation = null;
  }
  function clearJournal(message) {
    journalPending = null;
    journalRevision++;
    el('journalMessage').textContent = message;
    el('configurationJournal').hidden = true;
    el('configurationJournalState').textContent = '';
    el('configurationJournalId').textContent = '';
    clearJournalReservation();
    const placeholder = document.createElement('option'); placeholder.value = ''; placeholder.textContent = '請先查找本機交易紀錄';
    el('journalSelection').replaceChildren(placeholder);
  }
  function baseOrder() {
    const instrument_id = el('instrument').value;
    const strategy = el('strategy').value;
    const contracts = el('contracts').value;
    const leverage = Number(el('leverage').value);
    if (!config.symbols.includes(instrument_id) || !config.strategies.includes(strategy) || !config.leverage.includes(leverage) || leverage > config.max_leverage || !/^(?:0|[1-9][0-9]{0,19})(?:\.[0-9]{1,20})?$/.test(contracts) || !/[1-9]/.test(contracts)) throw Error('請檢查商品、策略、合約張數與槓桿上限。');
    const units = value => { const [whole, part = ''] = value.split('.'); return BigInt(whole + part.padEnd(20, '0')); };
    if (units(contracts) > units(config.max_contracts)) throw Error('張數超過本機設定上限，請調整後再確認。');
    return {instrument_id, strategy, contracts, leverage};
  }
  function clearPhrase(id, phrase) {
    if (!exact(id, phrase)) throw Error('請完整輸入畫面上的確認文字。');
    const value = el(id).value;
    el(id).value = '';
    return value;
  }
  function accepted(action, value, body) {
    const digest = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
    const invocation = typeof value.invocation_id === 'string' && value.invocation_id.length > 0 && value.invocation_id.length <= 128;
    if (value.status === 'qualification_no_trade') {
      const keys = [
        'action', 'classification', 'decision', 'disarm_confirmed',
        'execution_authority', 'execution_complete', 'invocation_id',
        'order_retry_authority', 'risk_hold_retained', 'status'
      ];
      const expectedAction = { 'arm-execute': 'arm_execute', 'entry-hold': 'entry_hold' };
      if (Object.hasOwn(expectedAction, action)
          && Object.keys(value).sort().join('|') === keys.join('|')
          && invocation && /^[a-f0-9]{32}$/.test(value.invocation_id)
          && value.action === expectedAction[action]
          && ((value.classification === 'original_gates_rejected'
               && ['WAIT', 'CANCEL', 'NO_TRADE'].includes(value.decision))
              || (value.classification === 'postpublication_recheck_rejected'
                  && value.decision === 'CANCEL'))
          && value.disarm_confirmed === true && value.risk_hold_retained === false
          && value.execution_complete === false && value.execution_authority === false
          && value.order_retry_authority === false) return 'qualification_no_trade';
      latch();
      throw Error('資格拒絕回覆無法核對，請保持停止並讀取狀態與紀錄。');
    }
    if (action === 'entry-hold') {
      if (invocation && value.action === 'entry_hold' && value.status === 'protected_hold' && value.classification === 'original_position_protected_hold_retained' && digest(value.reservation_id) && digest(value.hold_outcome_id) && digest(value.cleanup_outcome_id) && value.risk_hold_retained === true && value.entry_authority_revoked === true && value.execution_complete === false && value.execution_authority === false && value.order_retry_authority === false) {
        protectedReservation = value.reservation_id;
        journalReservation = null;
        el('reservation').value = value.reservation_id;
        return;
      }
      if (invocation && value.action === 'arm_execute' && value.status === 'zero_fill_flat_settled' && value.classification === 'terminal_zero_fill_flat_settled' && digest(value.closure_outcome_id) && digest(value.cleanup_outcome_id) && value.execution_complete === true && value.risk_hold_retained === false) return;
      latch(); throw Error('持倉或保護結果尚未確認。新增曝險已鎖定，請使用對帳編號核對；請勿重送。');
    }
    if (action === 'arm-execute') {
      const zero = value.status === 'zero_fill_flat_settled' && value.classification === 'terminal_zero_fill_flat_settled';
      const filled = value.status === 'filled_flat_settled' && value.classification === 'own_entry_and_close_filled_flat_settled' && digest(value.forensics_outcome_id);
      if (invocation && value.action === 'arm_execute' && (zero || filled) && digest(value.closure_outcome_id) && digest(value.cleanup_outcome_id) && value.execution_complete === true && value.risk_hold_retained === false) return;
      latch();
      throw Error('執行結果仍需對帳或核對。已保留回覆並鎖定新增曝險，請勿重送。');
    }
    if (action === 'configure-leverage') {
      if (invocation && value.action === 'configure_leverage' && ['settled','no_change'].includes(value.classification) && digest(value.configuration_outcome_id) && digest(value.receipt_sha256) && value.execution_authority === false && value.order_retry_authority === false) return;
    } else if (action === 'reconcile') {
      if (invocation && value.status === 'reconciliation_data' && value.reservation_id === body.reservation_id && digest(value.outcome_id) && digest(value.receipt_sha256) && typeof value.risk_hold_retained === 'boolean' && value.execution_authority === false && value.order_retry_authority === false && value.execution_complete === false) {
        if (value.reservation_id === protectedReservation && value.risk_hold_retained === false && value.fresh_resource_cleanup_confirmed === true && ['original_oco_full_exit_flat','original_oco_full_exit_flat_previously_reconciled'].includes(value.classification)) protectedReservation = null;
        return;
      }
    } else if (invocation && value.action === (action === 'clear-stop' ? 'clear_stop' : 'initialize_policy_counter') && value.status === 'operator_command_recorded_disarmed' && value.execution_complete === false) return;
    latch();
    throw Error('伺服器回覆與操作不符，結果不確定；請對帳。');
  }
  async function refreshAfterNoTrade() {
    clearJournal('正在重新讀取本機紀錄。');
    forgetStatus();
    const statusAt = statusRevision;
    const journalAt = journalRevision;
    const [currentStatus, currentJournal] = await Promise.allSettled([
      request('/api/demo-automation/status'),
      request('/api/demo-automation/native/journal?limit=100&version=2')
    ]);
    let statusReady = false;
    let journalReady = false;
    if (!safetyBusy && statusAt === statusRevision && currentStatus.status === 'fulfilled') {
      try { renderStatus(currentStatus.value); statusReady = true; } catch (_) { forgetStatus(); }
    }
    if (!safetyBusy && journalAt === journalRevision && currentJournal.status === 'fulfilled') {
      try { renderJournal(currentJournal.value); journalReady = true; }
      catch (_) { clearJournal('本機紀錄無法核對，請手動重新讀取。'); }
    }
    return statusReady && journalReady;
  }
  async function action(name, makeBody) {
    if (busy || ((uncertain || config.recovery_only) && name !== 'reconcile')) return;
    if (name !== 'reconcile' && (safetyBusy || protectedReservation !== null || journalBlocked() || !ready() || (['arm-execute','entry-hold','configure-leverage'].includes(name) && (!config.execution_enabled || status.emergency_stop !== false || status.locked !== false)))) {
      el('resultMessage').textContent = '請先讀取目前狀態與本機紀錄，確認已恢復、未 Arm 且沒有待對帳紀錄，並完成必要設定。'; return;
    }
    let body;
    try { body = makeBody(); }
    catch (error) { el('resultMessage').textContent = error.message; return; }
    const changesJournal = ['arm-execute','entry-hold','configure-leverage','reconcile'].includes(name);
    if (changesJournal) journalRevision++;
    busy = true; update();
    el('resultMessage').textContent = '已送出一次操作，等待伺服器回覆；不會自動重試。';
    let noTradeAccepted = false;
    try {
      const value = await request('/api/demo-automation/native/' + name, 'POST', body);
      show('result', value);
      const outcome = accepted(name, value, body);
      if (outcome === 'qualification_no_trade') {
        noTradeAccepted = true;
        const refreshed = await refreshAfterNoTrade();
        const decision = {WAIT:'等待',CANCEL:'取消',NO_TRADE:'不交易'}[value.decision];
        const statusNote = refreshed
          ? '目前狀態與本機紀錄已重新讀取。'
          : '狀態或紀錄未能重新核對，請手動讀取後再操作。';
        const gate = value.classification === 'postpublication_recheck_rejected'
          ? 'G12 後複查' : '原始資格閘';
        el('resultMessage').textContent =
          gate + '判定' + decision + '。已確認解除 Arm，沒有風險預留或送單。' + statusNote;
      } else if (config.recovery_only && name === 'reconcile') {
        el('resultMessage').textContent = value.risk_hold_retained ? '對帳完成，這筆交易的風險額度仍保留。' : '已核對平倉，這筆交易的風險額度已解除。緊急停止仍有效。';
      } else {
        el('resultMessage').textContent = protectedReservation !== null ? '已保留原 TP／SL 保護持倉，進場權限已撤銷。請追蹤原預留 ID ' + protectedReservation + '；不會自動平倉或加單。' : name === 'reconcile' ? '已取得對帳回覆。此頁不會據此自動解除不確定鎖定或重送。' : '已收到伺服器確認回覆。繼續操作前請重新讀取狀態。';
      }
      if (!changesJournal) forgetStatus();
    } catch (error) { el('resultMessage').textContent = error.message; }
    finally {
      if (changesJournal && !noTradeAccepted) {
        clearJournal('請重新讀取本機紀錄與目前狀態。');
        forgetStatus();
      }
      busy = false; update();
    }
  }
  async function safety(emergency) {
    if (safetyBusy) return;
    let body;
    try { if (emergency) body = {confirmation:clearPhrase('emergencyPhrase',config.phrases.emergency)}; }
    catch (error) { el('safetyMessage').textContent = error.message; return; }
    safetyBusy = true;
    forgetStatus();
    const revision = statusRevision;
    try {
      const value = await request('/api/demo-automation/' + (emergency ? 'emergency-stop' : 'stop'), 'POST', body);
      checkedStatus(value);
      if (value.armed !== false || (emergency && value.emergency_stop !== true)) { latch(); throw Error('停止狀態尚未確認。請保留紀錄並對帳。'); }
      show('safetyResult',value);
      if (revision === statusRevision) renderStatus(value);
      el('safetyMessage').textContent = emergency ? '伺服器已確認緊急停止。保護與對帳紀錄仍保留。' : '伺服器已確認停止；如有未決結果，仍須對帳。';
    } catch (error) { forgetStatus(); latch(); el('safetyMessage').textContent = error.message; }
    finally {
      statusRevision++;
      safetyBusy = false;
      update();
    }
  }
  function credentialsChanged() {
    clearJournal('尚未讀取本機紀錄，待處理數量未知。');
    if (config.g12_evidence_enabled) {
      g12Revision++;
      g12Busy = false;
      el('g12Selection').replaceChildren();
      el('g12Attempt').value = '';
      el('g12Message').textContent = '尚未讀取報告。';
      el('g12Result').textContent = '';
    }
    forgetStatus();
  }
  el('token').addEventListener('input',credentialsChanged);
  el('forget').addEventListener('click',() => { el('token').value = ''; credentialsChanged(); });
  el('reservation').addEventListener('input',() => {
    journalReservation = null;
    el('journalSelection').value = '';
    update();
  });
  el('refresh').addEventListener('click',async () => {
    const revision = statusRevision;
    try {
      const value = await request('/api/demo-automation/status');
      if (!safetyBusy && revision === statusRevision) renderStatus(value);
    }
    catch (error) {
      if (!safetyBusy && revision === statusRevision) { forgetStatus(); el('statusMessage').textContent = error.message; }
    }
  });
  el('loadJournal').addEventListener('click',async () => {
    if (busy) return;
    clearJournal('正在重新讀取本機紀錄。');
    const revision = journalRevision;
    update();
    try {
      const value = await request('/api/demo-automation/native/journal?limit=100&version=2');
      if (revision === journalRevision) renderJournal(value);
    }
    catch (error) {
      if (revision === journalRevision) { clearJournal(error.message); update(); }
    }
  });
  el('journalSelection').addEventListener('change',() => {
    const value = el('journalSelection').value;
    clearJournalReservation();
    if (/^[a-f0-9]{64}$/.test(value)) {
      journalReservation = value;
      el('reservation').value = value;
    }
    update();
  });
  if (config.g12_evidence_enabled) {
    const g12Path = '/api/demo-automation/native/g12-evidence';
    const g12States = {
      NO_PUBLICATION: '只有開始紀錄',
      NOT_READ: '已保存，檔案待核對',
      VERIFIED: '六個檔案與收據相符',
      UNAVAILABLE_OR_CHANGED: '檔案無法讀取或內容已變更'
    };
    async function readG12(verify) {
      const id = el('g12Selection').value;
      const attempt = el('g12Attempt').value;
      if (busy || g12Busy || token().length < 32 || (verify && (!g12Id.test(id) || !g12Id.test(attempt)))) return;
      const revision = ++g12Revision;
      g12Busy = true;
      el('g12Message').textContent = '讀取中。';
      el('g12Result').textContent = '';
      if (!verify) {
        el('g12Selection').replaceChildren();
        el('g12Attempt').value = '';
      }
      update();
      try {
        const path = verify ? g12Path + '?invocation_id=' + id + '&attempt_id=' + attempt : g12Path;
        const payload = await request(path);
        if (revision !== g12Revision) return;
        if (!payload || payload.schema_version !== 'ctcc.native_g12_evidence_readout.v1'
          || payload.source_authenticity_verified !== false || payload.execution_authority !== false
          || payload.order_retry_authority !== false || !Array.isArray(payload.entries)
          || payload.entries.length > 20 || typeof payload.truncated !== 'boolean'
          || payload.entries.some(row => !g12Id.test(row.invocation_id)
            || !/^[A-Za-z0-9][A-Za-z0-9_-]{0,95}$/.test(row.report_id)
            || !Object.hasOwn(g12States, row.files))
          || (verify && (payload.truncated || payload.entries.length !== 1 || payload.entries[0].invocation_id !== id))) {
          throw Error('報告回覆不完整。');
        }
        if (verify) {
          el('g12Message').textContent = g12States[payload.entries[0].files];
          show('g12Result', payload.entries[0]);
        } else {
          const options = payload.entries.map(row => {
            const option = document.createElement('option');
            option.value = row.invocation_id;
            option.textContent = row.report_id + ' · ' + g12States[row.files];
            return option;
          });
          el('g12Selection').replaceChildren(...options);
          el('g12Message').textContent = options.length ? (payload.truncated ? '顯示最新 20 筆。' : '請選取報告。') : '目前沒有本機報告。';
        }
      } catch (error) {
        if (revision === g12Revision) el('g12Message').textContent = error.message;
      } finally {
        if (revision === g12Revision) { g12Busy = false; update(); }
      }
    }
    el('loadG12').addEventListener('click', () => readG12(false));
    el('verifyG12').addEventListener('click', () => readG12(true));
    el('g12Selection').addEventListener('change', () => {
      el('g12Attempt').value = '';
      el('g12Message').textContent = '請輸入證據資料夾 ID。';
      el('g12Result').textContent = '';
      update();
    });
    el('g12Attempt').addEventListener('input', () => {
      el('g12Message').textContent = '請核對六個檔案。';
      el('g12Result').textContent = '';
      update();
    });
  }
  el('history').addEventListener('click',async () => {
    try { show('result',await request('/api/demo-automation/history?limit=20')); el('resultMessage').textContent = '已讀取近期紀錄。'; }
    catch (error) { el('resultMessage').textContent = error.message; }
  });
  el('stop').addEventListener('click',() => safety(false));
  el('emergencyStop').addEventListener('click',() => safety(true));
  if (!config.recovery_only) {
    el('clearStop').addEventListener('click',() => action('clear-stop',() => ({confirmation:clearPhrase('clearPhrase',config.phrases.clear)})));
    el('initializeCounter').addEventListener('click',() => action('initialize-policy-counter',() => ({confirmation:clearPhrase('counterPhrase',config.phrases.counter)})));
    el('configureLeverage').addEventListener('click',() => action('configure-leverage',() => {
      const order = baseOrder();
      return {instrument_id:order.instrument_id,strategy:order.strategy,contracts:order.contracts,leverage_ceiling:order.leverage,confirmation:clearPhrase('leveragePhrase',config.phrases.leverage)};
    }));
    el('armExecute').addEventListener('click',() => action('arm-execute',() => {
      const order = baseOrder();
      if (!exact('armPhrase',config.phrases.arm) || !exact('executePhrase',config.phrases.execute)) throw Error('請完整輸入兩項 Arm 與執行確認文字。');
      return {...order,arm_confirmation:clearPhrase('armPhrase',config.phrases.arm),execute_confirmation:clearPhrase('executePhrase',config.phrases.execute)};
    }));
    el('entryHold').addEventListener('click',() => action('entry-hold',() => {
      const order = baseOrder();
      if (!exact('armPhrase',config.phrases.arm) || !exact('executePhrase',config.phrases.execute) || !exact('holdPhrase',config.phrases.hold)) throw Error('請完整輸入 Arm、執行與保留原 TP／SL 三項確認文字。');
      return {...order,arm_confirmation:clearPhrase('armPhrase',config.phrases.arm),execute_confirmation:clearPhrase('executePhrase',config.phrases.execute),hold_confirmation:clearPhrase('holdPhrase',config.phrases.hold)};
    }));
  }
  el('reconcile').addEventListener('click',() => action('reconcile',() => {
    if (!/^[a-f0-9]{64}$/.test(el('reservation').value)) throw Error('請輸入完整 64 字元預留 ID。');
    return {reservation_id:el('reservation').value};
  }));
  update();
})();
"""

_OBSERVATION_SCRIPT = r"""
(() => {
  'use strict';
  const el = id => document.getElementById(id);
  const statusFields = [
    ['recoveredState', 'recovered', true, '已確認'],
    ['armState', 'armed', false, '未 Arm'],
    ['stopState', 'emergency_stop', true, '已停止'],
    ['lockState', 'locked', true, '已鎖定']
  ];
  const token = () => el('token').value.trim();
  const requests = {refresh: 0, history: 0, exposure: 0};
  const exposureRefusals = new Map([
    ['busy', '本機正在執行另一項曝險核對。'],
    ['settings_unconfirmed', '無法確認本機 Demo 停止模式設定。'],
    ['identity_unconfirmed', '無法確認已綁定的 Demo 帳戶或資料庫角色。'],
    ['local_state_unconfirmed', '無法確認本機停止狀態或未結交易紀錄。'],
    ['local_state_changed', '核對期間本機狀態已變更，本次結果無效。'],
    ['exchange_inventory_unconfirmed', '無法確認本次交易所曝險資料完整且仍有效。'],
    ['evidence_unconfirmed', '無法確認本次曝險核對證據已保存並讀回。']
  ]);
  function clearStatus() {
    for (const [id] of statusFields) el(id).textContent = '未知';
    el('statusMessage').textContent = '尚未讀取狀態。';
    el('statusDetail').textContent = '';
  }
  function credentialsChanged() {
    const disabled = token().length < 32;
    for (const id of ['refresh', 'history', 'exposure']) {
      requests[id]++;
      el(id).disabled = disabled;
    }
    clearStatus();
    el('result').textContent = '';
    el('resultMessage').textContent = '尚未讀取紀錄。';
    el('exposureResult').textContent = '';
    el('exposureMessage').textContent = '尚未核對交易所曝險。';
  }
  async function read(id, path, message, render) {
    const auth = token();
    if (auth.length < 32) return;
    const revision = ++requests[id];
    try {
      const response = await fetch(path, {
        method: 'GET', headers: {'X-CTCC-Token': auth, 'Accept': 'application/json'},
        credentials: 'omit', redirect: 'error', mode: 'same-origin', cache: 'no-store', referrerPolicy: 'no-referrer'
      });
      if (!response.ok) {
        if (id === 'exposure' && response.status === 409) {
          if (revision === requests[id]) {
            const reason = response.headers.get('X-CTCC-Reconciliation-Reason');
            el(message).textContent = exposureRefusals.get(reason) ?? '本次無法確認交易所曝險。';
          }
          return;
        }
        throw Error();
      }
      const type = response.headers.get('content-type') || '';
      const body = await response.text();
      if (!type.toLowerCase().includes('application/json') || body.length > 131072) throw Error();
      if (revision === requests[id]) render(JSON.parse(body), auth);
    } catch (_) {
      if (revision !== requests[id]) return;
      if (id === 'refresh') clearStatus();
      else el(id === 'history' ? 'result' : 'exposureResult').textContent = '';
      el(message).textContent = '無法確認本機讀取結果。請檢查服務與操作權杖。';
    }
  }
  el('token').addEventListener('input', credentialsChanged);
  el('forget').addEventListener('click', () => { el('token').value = ''; credentialsChanged(); });
  el('refresh').addEventListener('click', () => read('refresh', '/api/demo-automation/status', 'statusMessage', value => {
    if (!value || statusFields.some(([,key,expected]) => value[key] !== expected)) throw Error();
    const state = {};
    for (const [id, key, expected, label] of statusFields) {
      el(id).textContent = label;
      state[key] = expected;
    }
    el('statusDetail').textContent = JSON.stringify(state, null, 2);
    el('statusMessage').textContent = '本機已停止並撤銷 Arm。';
  }));
  el('history').addEventListener('click', () => read('history', '/api/demo-automation/history?limit=20', 'resultMessage', (value, auth) => {
    if (!Array.isArray(value) || value.length > 20) throw Error();
    el('result').textContent = JSON.stringify(value, (key, item) => {
      if (/token|secret|passphrase|password|api.?key|authorization/i.test(key)) return '[已隱藏]';
      return typeof item === 'string' ? item.split(auth).join('[已隱藏]') : item;
    }, 2);
    el('resultMessage').textContent = '已讀取近期本機紀錄。';
  }));
  el('exposure').addEventListener('click', () => {
    el('exposureResult').textContent = '';
    el('exposureMessage').textContent = '正在核對本次交易所曝險。';
    read('exposure', '/api/demo-automation/native/current-reconciliation', 'exposureMessage', value => {
      if (!value || !['0062', '0063'].includes(value.database_head)
          || value.owner_only_local_tables_verified !== (value.database_head === '0063')
          || value.execution_authority !== false || value.account_complete !== false
          || typeof value.expires_at !== 'string' || !(Date.parse(value.expires_at) > Date.now())
          || typeof value.receipt_sha256 !== 'string' || !/^[a-f0-9]{64}$/.test(value.receipt_sha256)
          || !['CURRENT_INVENTORY_EMPTY', 'CURRENT_EXPOSURE_OBSERVED'].includes(value.status)) throw Error();
      el('exposureMessage').textContent = value.status === 'CURRENT_INVENTORY_EMPTY'
        ? '本次檢查的交易所項目未見持倉或待成交單。'
        : '本次檢查發現交易所曝險。';
      el('exposureResult').textContent = JSON.stringify({
        checked_at: value.checked_at,
        expires_at: value.expires_at,
        counts: value.current_inventory_row_counts,
        owner_only_local_tables_verified: value.owner_only_local_tables_verified,
        receipt_sha256: value.receipt_sha256
      }, null, 2);
    });
  });
  credentialsChanged();
})();
"""


def _configuration(settings):
    symbols = settings.okx_demo_allowed_symbol_list
    maximum = settings.okx_demo_max_leverage
    quantity = settings.okx_demo_max_order_size_contracts
    switches = (
        settings.okx_demo_allow_order_writes,
        settings.okx_demo_auto_execution,
        settings.okx_ws_enabled,
    )
    if (
        type(symbols) is not list
        or not 0 < len(symbols) <= 20
        or len(set(symbols)) != len(symbols)
        or any(
            type(s) is not str
            or s not in REVIEWED_DEMO_INSTRUMENT_IDS
            or re.fullmatch(r"[A-Z0-9]{1,16}-USDT-SWAP", s) is None
            for s in symbols
        )
        or type(maximum) is not int
        or not 1 <= maximum <= 125
        or type(quantity) is not Decimal
        or not quantity.is_finite()
        or not 0 < quantity < Decimal("1e20")
        or quantity.as_tuple().exponent < -20
        or len(quantity.as_tuple().digits) > 40
        or any(type(s) is not bool for s in switches)
    ):
        raise ValueError("native_manual_dashboard_configuration_refused")
    return {
        "symbols": symbols,
        "strategies": list(get_args(NativeDemoStrategyV2)),
        "leverage": list(_LEVERAGE),
        "max_leverage": maximum,
        "max_contracts": format(quantity, "f"),
        "execution_enabled": all(switches) and maximum >= 3,
        "phrases": {
            "arm": ARM_PHRASE,
            "execute": EXECUTE_PHRASE,
            "emergency": EMERGENCY_STOP_PHRASE,
            "clear": CLEAR_CONFIRMATION_V2,
            "counter": COUNTER_CONFIRMATION_V1,
            "leverage": CONFIGURE_LEVERAGE_CONFIRMATION_V1,
            "hold": PROTECTED_ENTRY_CONFIRMATION_V1,
        },
    }


def _phrase(label, field, phrase):
    return f'<label>{html.escape(label)}<code>{html.escape(phrase)}</code><input id="{field}" class="phrase" autocomplete="off" spellcheck="false" aria-label="{html.escape(label)}確認文字" placeholder="請完整輸入上方文字"></label>'


def render_manual_demo_dashboard_0056_v1(
    settings, *, recovery_only=False, observation_only=False, g12_evidence_enabled=False
):
    if (
        type(recovery_only) is not bool
        or type(observation_only) is not bool
        or type(g12_evidence_enabled) is not bool
        or (recovery_only and observation_only)
    ):
        raise ValueError("native_manual_dashboard_profile_invalid")
    if observation_only:
        config = {}
        title = "Demo 停止狀態"
        description = "只讀顯示本機停止狀態與近期紀錄。交易所曝險與保護狀態需另行核對。"
    elif recovery_only:
        config = {
            "recovery_only": True,
            "phrases": {"emergency": EMERGENCY_STOP_PHRASE},
        }
        title = "Demo 對帳"
        description = "查找預留交易、核對成交與保護，並保留啟動時的緊急停止。"
        initialization = ""
        entry_controls = '<p id="progress" class="note" role="status">等待手動操作</p>'
    else:
        config = _configuration(settings)
        title = "Demo 手動控制"
        description = "讀取狀態、完成恢復，再手動執行一次。所有交易仍須通過完整驗證。"
        symbols = "".join(
            f'<option value="{html.escape(s)}">{html.escape(s)}</option>'
            for s in config["symbols"]
        )
        strategies = "".join(
            f'<option value="{name}">{label}</option>'
            for name, label in zip(config["strategies"], _STRATEGY_LABELS, strict=True)
        )
        leverage = "".join(
            f'<option value="{value}"{" disabled" if value > config["max_leverage"] else ""}>{value}x{"（超過設定上限）" if value > config["max_leverage"] else ""}</option>'
            for value in _LEVERAGE
        )
        mode_note = (
            "每次僅執行一個完整驗證流程；槓桿為上限，實際風險由伺服器重新計算。"
            if config["execution_enabled"]
            else "目前設定未開啟完整交易開關，僅可讀取狀態、停止與執行恢復程序。"
        )
        initialization = f"""<section class="card"><h2><span class="step">02</span>恢復與初始化</h2><p class="note">先用「讀取狀態」及「查找本機交易紀錄」確認復原狀態與待對帳數。首次使用時初始化風控計數器，再核對並清除停止。清除停止後仍為未 Arm。</p>{_phrase("初始化風控計數器", "counterPhrase", COUNTER_CONFIRMATION_V1)}<button id="initializeCounter" disabled>初始化一次</button><div class="separator"></div>{_phrase("清除停止", "clearPhrase", CLEAR_CONFIRMATION_V2)}<button id="clearStop" disabled>核對並清除停止</button></section>"""
        entry_controls = f"""<section class="card wide"><h2><span class="step">03</span>商品與風險設定</h2><p class="note">{mode_note} 本機設定的槓桿上限：{config["max_leverage"]}x，合約張數上限：{config["max_contracts"]}。</p><div class="fields"><label>永續合約<select id="instrument">{symbols}</select></label><label>進場策略<select id="strategy">{strategies}</select></label><label>合約張數<input id="contracts" inputmode="decimal" autocomplete="off" placeholder="依商品合約規格填入，例：1"></label><label>槓桿上限<select id="leverage">{leverage}</select></label></div>{_phrase("空倉時設定槓桿", "leveragePhrase", CONFIGURE_LEVERAGE_CONFIRMATION_V1)}<button id="configureLeverage" disabled>核對空倉並設定槓桿</button></section>
<section class="card"><h2><span class="step">04</span>正常 Demo 開倉</h2><p class="note">通過完整驗證並成交後，保留原 TP／SL 的交易所保護，等待原保護出場。每次只授權一次進場，成交後撤銷進場權限；不會改價、加單或自動重送。</p>{_phrase("本次 Arm", "armPhrase", ARM_PHRASE)}{_phrase("本次執行", "executePhrase", EXECUTE_PHRASE)}{_phrase("保留原 TP／SL", "holdPhrase", PROTECTED_ENTRY_CONFIRMATION_V1)}<button id="entryHold" disabled>驗證開倉並保留原保護</button><details><summary>工程進出場驗收</summary><p class="note">此流程在成交並核對保護後，立即嘗試受控平倉，用於進出場驗收。</p><button id="armExecute" class="secondary" disabled>進出場驗收：成交後立即受控平倉</button></details><p id="progress" class="note" role="status">等待手動操作</p></section>"""
    g12_tools = ""
    if g12_evidence_enabled and not observation_only:
        config["g12_evidence_enabled"] = True
        g12_tools = """<section class="card"><h2>G12 報告核對</h2>
<button id="loadG12" class="secondary" disabled>讀取近期報告</button>
<label>報告<select id="g12Selection"></select></label>
<label>證據資料夾 ID<input id="g12Attempt" class="phrase" autocomplete="off" spellcheck="false"
 maxlength="32" placeholder="輸入 g12-evidence 的上一層資料夾名稱"></label>
<button id="verifyG12" class="secondary" disabled>核對六個檔案</button>
<p id="g12Message" class="note" role="status">尚未讀取報告。</p>
<pre id="g12Result" aria-label="G12 檔案核對收據"></pre></section>"""
    script = (
        _OBSERVATION_SCRIPT
        if observation_only
        else _SCRIPT.replace(
            "__CONFIG__", json.dumps(config, ensure_ascii=True, separators=(",", ":"))
        )
    )
    body = f"""<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>CTCC · {title}</title><style>{_STYLE}</style></head><body><main>
<header><div><div class="eyebrow">CTCC V2 · LOCAL CONTROL</div><h1>{title}</h1><p class="muted">{description}</p></div><span class="pill">OKX 模擬交易</span></header>
<section class="card"><h2><span class="step">01</span>連線與目前狀態</h2><label>本機 CTCC 操作權杖<input id="token" type="password" autocomplete="off" spellcheck="false" placeholder="輸入本機私人設定中的操作權杖"></label><div class="row"><button id="refresh" disabled>讀取狀態</button><button id="history" class="secondary" disabled>舊流程紀錄</button><button id="forget" class="secondary">清除權杖</button><small>只保留於本頁記憶體，關閉或重新載入後需重輸。</small></div><div class="status-grid"><div><span>啟動恢復</span><strong id="recoveredState">未知</strong></div><div><span>Arm</span><strong id="armState">未知</strong></div><div><span>緊急停止</span><strong id="stopState">未知</strong></div><div><span>鎖定狀態</span><strong id="lockState">未知</strong></div></div><p id="statusMessage" class="note" role="status">尚未讀取狀態。</p><details><summary>查看本機狀態回覆</summary><pre id="statusDetail"></pre></details></section>
"""
    if observation_only:
        body += '<section class="card"><h2>交易所曝險核對</h2><p class="note">核對持倉、普通單和策略單，並在收據標示已驗證的本機帳本範圍。完整帳戶歷史另行核對。</p><button id="exposure" disabled>立即核對</button><p id="exposureMessage" role="status">尚未核對交易所曝險。</p><pre id="exposureResult" aria-label="曝險核對收據"></pre></section><section class="card"><h2>近期本機紀錄</h2><p id="resultMessage" role="status">尚未讀取紀錄。</p><pre id="result" aria-label="紀錄回覆"></pre></section>'
    else:
        body += f"""<div id="uncertain" class="warning" hidden role="alert">操作結果不確定：此頁已鎖定新增曝險。請保留紀錄，使用預留 ID 對帳；請勿重送。對帳回覆不會自動解除此鎖定。</div>
<div class="grid">{initialization}
<section class="card safety"><h2>安全控制</h2><p class="note">長時間執行中仍可操作。停止不會靜默平倉或取消既有保護。</p><button id="stop" class="secondary" disabled>停止並撤銷本機 Arm</button><div class="separator"></div>{_phrase("緊急停止", "emergencyPhrase", EMERGENCY_STOP_PHRASE)}<button id="emergencyStop" class="danger" disabled>緊急停止</button><p id="safetyMessage" class="note" role="status"></p><details><summary>查看停止回覆</summary><pre id="safetyResult"></pre></details></section>
{entry_controls}
<section class="card"><h2>未決結果對帳</h2><p class="note">送出後斷線或重新啟動，可先從本機找回交易，再讀取交易所核對。查詢與對帳不會重新送單。</p><button id="loadJournal" class="secondary" disabled>查找本機交易紀錄</button><p id="journalMessage" class="note" role="status">尚未讀取本機紀錄，待處理數量未知。</p><div id="configurationJournal" class="warning" hidden><strong>待復原的槓桿設定</strong><p id="configurationJournalState"></p><code id="configurationJournalId"></code><p>請保持停止並保留此設定意圖 ID。</p></div><label>選取交易<select id="journalSelection" disabled><option value="">請先查找本機交易紀錄</option></select></label><label>預留 ID<input id="reservation" class="phrase" autocomplete="off" spellcheck="false" maxlength="64" placeholder="請從原操作紀錄複製完整 64 字元 ID"></label><button id="reconcile" disabled>對帳此預留紀錄</button><p class="note">若查詢失敗，請保持停止；不可將無法讀取當成沒有持倉或未曾送出。</p></section>
{g12_tools}
<section class="card wide"><h2>操作結果</h2><p id="resultMessage" role="status">尚未送出操作。</p><pre id="result" aria-label="操作回覆"></pre></section></div>"""
    body += f"</main><script>{script}</script></body></html>"
    digest = lambda text: base64.b64encode(
        hashlib.sha256(text.encode("utf-8")).digest()
    ).decode("ascii")
    return HTMLResponse(
        body,
        headers={
            "Content-Security-Policy": f"default-src 'none'; script-src 'sha256-{digest(script)}'; style-src 'sha256-{digest(_STYLE)}'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'; object-src 'none'",
            "Cache-Control": "no-store",
            "Pragma": "no-cache",
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
            "X-Frame-Options": "DENY",
            "Cross-Origin-Resource-Policy": "same-origin",
            "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=()",
        },
    )


async def manual_demo_dashboard_0056_v1(request: Request):
    try:
        head = request.app.state.native_manual_demo_database_head
        return render_manual_demo_dashboard_0056_v1(
            None if head in ("0062", "0063") else get_settings(),
            recovery_only=head == "0059",
            observation_only=head in ("0062", "0063"),
            g12_evidence_enabled=head in ("0057", "0058", "0059"),
        )
    except Exception:  # noqa: BLE001 -- no configured setting or secret may enter an error page.
        raise HTTPException(
            status_code=503, detail="native_manual_dashboard_configuration_unavailable"
        ) from None
