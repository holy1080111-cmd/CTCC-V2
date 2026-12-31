"""Standalone, self-contained page for untrusted offline snapshot analysis."""

from app.dashboard.snapshot_receipt import (
    SNAPSHOT_ANALYSIS_SCRIPT,
    SNAPSHOT_RECEIPT_SCRIPT,
    SNAPSHOT_SUMMARY_HTML,
    SNAPSHOT_SUMMARY_STYLE,
)

OFFLINE_SNAPSHOT_ONLY_HEADERS = {
    "Cache-Control": "no-store, max-age=0",
    "Pragma": "no-cache",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cross-Origin-Opener-Policy": "same-origin",
    "Cross-Origin-Resource-Policy": "same-origin",
    "Permissions-Policy": "camera=(), microphone=(), geolocation=(), payment=(), usb=()",
    "Content-Security-Policy": (
        "default-src 'none'; connect-src 'self'; "
        "style-src 'unsafe-inline'; script-src 'unsafe-inline'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
}

OFFLINE_SNAPSHOT_ONLY_HTML = (
    r"""<!doctype html>
<html lang="zh-Hant">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>CTCC 離線快照分析</title>
  <style>
    :root { color-scheme: dark; font-family: system-ui, "Noto Sans TC", sans-serif; }
    body { margin: 0; background: #071019; color: #ecf4ff; }
    main { width: min(820px, calc(100% - 32px)); margin: 32px auto; }
    h1 { margin-bottom: 8px; }
    p { line-height: 1.65; color: #bfd0e2; }
    a { color: #8dbfff; }
    section { background: #101b27; border: 1px solid #30445b; border-radius: 14px;
              padding: 20px; margin: 18px 0; }
    .warning { border-color: #b88b38; color: #ffe0a0; }
    label { display: block; margin: 16px 0 6px; font-weight: 600; }
    input { display: block; max-width: 100%; width: 100%; padding: 10px;
            border: 1px solid #526982; border-radius: 8px; background: #08131e;
            color: #ecf4ff; }
    button { margin-top: 16px; padding: 10px 17px; border: 1px solid #78acfa;
             border-radius: 8px; background: #224978; color: white; cursor: pointer; }
    button:disabled { cursor: wait; opacity: 0.6; }
"""
    + SNAPSHOT_SUMMARY_STYLE
    + r"""
    pre { overflow: auto; max-height: 65vh; white-space: pre-wrap; word-break: break-word;
          padding: 16px; border: 1px solid #30445b; border-radius: 8px;
          background: #08131e; color: #e6f0ff; }
  </style>
</head>
<body>
<main>
  <a href="/readiness">查看本機狀態</a>
  <h1>CTCC 離線快照分析</h1>
  <p>匯入已儲存的 MarketSnapshot JSON。此工具只在本機重新計算分析，
     不連接交易所、資料庫或 Paper 帳本，也不送出訂單。</p>
  <section class="warning">
    匯入資料來源未經驗證，結果只供離線觀察；交易資格與執行權限維持關閉。
  </section>
  <section>
    <label for="token">本機 CTCC API Token</label>
    <input id="token" type="password" autocomplete="off" spellcheck="false">
    <label for="snapshot">MarketSnapshot JSON（最多 1 MiB）與選填的匯出核對單</label>
    <input id="snapshot" type="file" accept=".json,application/json" multiple aria-describedby="snapshotHint">
    <p id="snapshotHint">有核對單時，在同一個視窗選取兩個檔案。</p>
    <button id="analyze" type="button">開始離線分析</button>
    <p id="status" role="status" aria-live="polite">尚未分析。</p>
  </section>
"""
    + SNAPSHOT_SUMMARY_HTML
    + r"""
  <p>Token 僅用於本次請求，不儲存在瀏覽器。此頁不載入外部字型、程式或圖片。</p>
</main>
<script>
"use strict";
"""
    + SNAPSHOT_RECEIPT_SCRIPT
    + r"""
"""
    + SNAPSHOT_ANALYSIS_SCRIPT
    + r"""
</script>
</body>
</html>
"""
)
