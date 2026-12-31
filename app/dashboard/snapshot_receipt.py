"""Browser-only consistency check for the optional public snapshot receipt."""

SNAPSHOT_RECEIPT_SCRIPT = r"""
const SNAPSHOT_RECEIPT_LIMIT = 8192;
const SNAPSHOT_RECEIPT_NAME = /(?:^snapshot-receipt|\.receipt)\.json$/i;
const SNAPSHOT_DIGEST = /^[a-f0-9]{64}$/;
const SNAPSHOT_RECEIPT_FIELDS = [
  "as_of", "environment", "execution_authority", "historical_availability_verified",
  "instrument_id", "journal_sha256", "packet_sha256", "plan_sha256", "schema",
  "snapshot_sha256", "source_authenticity_verified"
];

function selectSnapshotFiles(files) {
  if (!files || files.length < 1 || files.length > 2) return null;
  const selected = Array.from(files);
  const receipts = selected.filter(file => SNAPSHOT_RECEIPT_NAME.test(file.name));
  const snapshots = selected.filter(file => !SNAPSHOT_RECEIPT_NAME.test(file.name));
  if (snapshots.length !== 1 || receipts.length > 1) return null;
  return {snapshot: snapshots[0], receipt: receipts[0]};
}

async function checkSnapshotReceipt(snapshot, receipt) {
  if (!receipt) return {file: snapshot, digest: null};
  if (receipt.size < 1 || receipt.size > SNAPSHOT_RECEIPT_LIMIT || !globalThis.crypto?.subtle) {
    return null;
  }
  const raw = await receipt.text();
  const fields = JSON.parse(raw);
  if (fields === null || typeof fields !== "object" ||
      JSON.stringify(Object.keys(fields)) !== JSON.stringify(SNAPSHOT_RECEIPT_FIELDS) ||
      JSON.stringify(fields) !== raw ||
      fields.schema !== "ctcc.local_analysis.public_snapshot_export.v1" ||
      fields.environment !== "anonymous_global_public" ||
      fields.source_authenticity_verified !== false ||
      fields.historical_availability_verified !== false ||
      fields.execution_authority !== false ||
      !["journal_sha256", "packet_sha256", "plan_sha256", "snapshot_sha256"].every(
        key => typeof fields[key] === "string" && SNAPSHOT_DIGEST.test(fields[key])
      ) ||
      typeof fields.instrument_id !== "string" ||
      typeof fields.as_of !== "string" || !fields.as_of.endsWith("+00:00")) {
    return null;
  }
  const exactBytes = await snapshot.arrayBuffer();
  const digestBytes = await crypto.subtle.digest("SHA-256", exactBytes);
  const digest = Array.from(new Uint8Array(digestBytes), value => value.toString(16).padStart(2, "0"))
    .join("");
  if (digest !== fields.snapshot_sha256) return null;
  const market = JSON.parse(new TextDecoder("utf-8", {fatal: true}).decode(exactBytes));
  if (market === null || typeof market !== "object" ||
      market.instrument_id !== fields.instrument_id ||
      market.received_at !== fields.as_of.replace(/\+00:00$/, "Z")) {
    return null;
  }
  return {file: exactBytes, digest};
}

function snapshotAnalysisFinished(digest) {
  const pairing = digest ? "核對單與快照相符。" : "未提供核對單。";
  return "分析完成。" + pairing + "匯入來源仍未驗證，交易資格維持拒絕。";
}
"""

SNAPSHOT_SUMMARY_STYLE = r"""
    dl { display: grid; grid-template-columns: repeat(auto-fit, minmax(130px, 1fr));
         gap: 12px; }
    dt { color: #bfd0e2; font-size: .9rem; }
    dd { margin: 5px 0 0; font-weight: 650; overflow-wrap: anywhere; }
    table { width: 100%; border-collapse: collapse; margin: 12px 0 22px; }
    th, td { text-align: left; border-bottom: 1px solid #30445b; padding: 10px 4px; }
    summary { cursor: pointer; color: #8dbfff; }
"""

SNAPSHOT_SUMMARY_HTML = r"""
  <section id="analysisSection" hidden class="panel" aria-labelledby="analysisHeading">
    <h2 id="analysisHeading">分析結果</h2>
    <p>快照時間（UTC） <time id="captureTime"></time></p>
    <dl>
      <div><dt>合約</dt><dd id="contract"></dd></div>
      <div><dt>快照價格</dt><dd id="capturePrice"></dd></div>
      <div><dt>市場型態</dt><dd id="regime"></dd></div>
      <div><dt>綜合方向</dt><dd id="bias"></dd></div>
    </dl>
    <table aria-label="四個週期的分析">
      <thead><tr><th scope="col">週期</th><th scope="col">方向</th><th scope="col">波動</th><th scope="col">資料檢查</th></tr></thead>
      <tbody id="timeframes"></tbody>
    </table>
    <details><summary>完整 JSON 結果</summary><pre id="result"></pre></details>
  </section>
"""

SNAPSHOT_ANALYSIS_SCRIPT = r"""
const MAX_SNAPSHOT_BYTES = 1024 * 1024;
const tokenInput = document.getElementById("token");
const fileInput = document.getElementById("snapshot");
const button = document.getElementById("analyze");
const status = document.getElementById("status");
const analysisSection = document.getElementById("analysisSection");
const result = document.getElementById("result");
const intervals = ["4H", "1H", "15m", "5m"];
const directionLabels = {long: "偏多", short: "偏空", neutral: "中性"};
const volatilityLabels = {low: "低", normal: "正常", high: "高", extreme: "極高"};
const regimeLabels = {insufficient_data: "資料不足", unstable_transition: "不穩定轉折",
  high_volatility: "高波動", bull_trend: "多頭趨勢", bear_trend: "空頭趨勢",
  compression: "波動收斂", range_or_transition: "盤整或轉折"};

function clearResult() {
  analysisSection.hidden = true;
  result.textContent = "";
  const time = document.getElementById("captureTime");
  time.textContent = "";
  time.dateTime = "";
  for (const id of ["contract", "capturePrice", "regime", "bias"]) {
    document.getElementById(id).textContent = "";
  }
  document.getElementById("timeframes").replaceChildren();
}

fileInput.addEventListener("change", () => {
  clearResult();
  status.textContent = fileInput.files.length ? "已選取檔案，請開始分析。" : "尚未分析。";
});

function fail(message) {
  clearResult();
  status.textContent = message;
}

function accepted(value) {
  const analysis = value?.analysis;
  return value !== null && typeof value === "object" && analysis &&
    value.schema_version === "ctcc.offline_snapshot_analysis.v1" &&
    /^[a-f0-9]{64}$/.test(value.input_sha256) &&
    value.source_authenticity_verified === false &&
    value.execution_authority === false &&
    analysis.trade_ready === false &&
    Array.isArray(analysis.blockers) &&
    analysis.blockers.includes("imported_snapshot_unverified") &&
    typeof analysis.instrument_id === "string" &&
    typeof analysis.price === "string" &&
    typeof analysis.regime === "string" &&
    typeof analysis.generated_at === "string" &&
    analysis.generated_at.endsWith("Z") &&
    Object.hasOwn(directionLabels, analysis.overall_bias) &&
    intervals.every(name => {
      const row = analysis.timeframe_analyses?.[name];
      return row && row.timeframe === name &&
        Object.hasOwn(directionLabels, row.directional_bias) &&
        Object.hasOwn(volatilityLabels, row.volatility) &&
        typeof row.data_quality_ok === "boolean";
    });
}

function showAnalysis(value) {
  const analysis = value.analysis;
  const captureTime = document.getElementById("captureTime");
  captureTime.dateTime = analysis.generated_at;
  captureTime.textContent = analysis.generated_at.slice(0, -1).replace("T", " ");
  document.getElementById("contract").textContent = analysis.instrument_id;
  document.getElementById("capturePrice").textContent = analysis.price;
  document.getElementById("regime").textContent =
    Object.hasOwn(regimeLabels, analysis.regime) ? regimeLabels[analysis.regime] : analysis.regime;
  document.getElementById("bias").textContent = directionLabels[analysis.overall_bias];
  const rows = intervals.map(name => {
    const reading = analysis.timeframe_analyses[name];
    const row = document.createElement("tr");
    const title = document.createElement("th");
    title.scope = "row";
    title.textContent = name;
    row.append(title);
    for (const label of [directionLabels[reading.directional_bias],
                         volatilityLabels[reading.volatility],
                         reading.data_quality_ok ? "通過" : "有缺漏或異常"]) {
      const cell = document.createElement("td");
      cell.textContent = label;
      row.append(cell);
    }
    return row;
  });
  document.getElementById("timeframes").replaceChildren(...rows);
  result.textContent = JSON.stringify(value, null, 2);
  analysisSection.hidden = false;
}

button.addEventListener("click", async () => {
  clearResult();
  const token = tokenInput.value.trim();
  tokenInput.value = "";
  const chosen = selectSnapshotFiles(fileInput.files);
  if (!token) { fail("請輸入本機 API Token。"); return; }
  if (!chosen || chosen.snapshot.size === 0 || chosen.snapshot.size > MAX_SNAPSHOT_BYTES) {
    fail("請選取一個 1 MiB 以下的非空快照。核對單最多一份。");
    return;
  }
  button.disabled = true;
  fileInput.disabled = true;
  status.textContent = "離線分析中…";
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 30000);
  try {
    const checked = await checkSnapshotReceipt(chosen.snapshot, chosen.receipt).catch(() => null);
    if (!checked) { fail("快照與核對單檢查未通過，未送出分析。"); return; }
    const {file, digest} = checked;
    const response = await fetch("/api/analysis/snapshot", {
      method: "POST",
      headers: {"Content-Type": "application/json", "X-CTCC-Token": token},
      body: file,
      credentials: "omit",
      cache: "no-store",
      redirect: "error",
      referrerPolicy: "no-referrer",
      signal: controller.signal
    });
    if (response.status === 401 || response.status === 403) {
      fail("本機 API Token 驗證失敗，請重新輸入。");
      return;
    }
    if (response.status === 413) { fail("檔案超過容量上限。"); return; }
    if (response.status === 422) { fail("快照資料檢查未通過。"); return; }
    if (!response.ok) { fail("本機分析暫時無法完成。"); return; }
    const value = await response.json();
    if (!accepted(value) || (digest && digest !== value.input_sha256)) {
      fail("分析結果格式或檔案雜湊不符，未顯示資料。"); return;
    }
    showAnalysis(value);
    status.textContent = snapshotAnalysisFinished(digest);
  } catch {
    fail("本機分析連線中斷或逾時。");
  } finally {
    clearTimeout(timer);
    button.disabled = false;
    fileInput.disabled = false;
  }
});
"""
