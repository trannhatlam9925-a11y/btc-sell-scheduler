#!/usr/bin/env python3
"""
Independent External Health Watchdog for BTC SELL Bot (Render Free Singapore).

Runs strictly OUTSIDE Render (e.g. GitHub Actions Public Repo `btc-sell-scheduler` every 15 min, $0/mo).
Uses GitHub Encrypted Secrets (`TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`) — ZERO secrets stored in git!

Alerting Rules (Approved Req 6):
- Alerts Telegram if:
  1. Render `/health` is unreachable / HTTP 5xx after bounded retries (`RENDER_HTTP_502_OR_DOWN`).
  2. >= 2 consecutive M15 closed bars missed (`bar_lag >= 2` or `>= 30 min` behind expected closed M15 bar).
  3. No `SCAN_COMPLETED` recorded in the last 35 minutes (`NO_SCAN_COMPLETED_35M`).
  4. Active API/data error (`last_error` non-empty) or GitHub State Sync blocked a SELL alert (`STATE_SYNC_BLOCKED`)
     or Telegram `UNCERTAIN` / `FAILED_DEFINITE` dispatch claim stuck (`TELEGRAM_DELIVERY_ERROR`).
- Anti-spam: persists non-secret incident state (`healthy` / `alerting`, `last_alert_ts`, `cause`) in
  a lightweight state file committed on a dedicated branch or cache (or GHA artifact/branch) with 6h cooldown
  for the same cause, AND immediately sends a RECOVERY notification when the bot returns healthy!
- Zero strategy code touched; strictly read-only on `/health`.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import pathlib
import sys
import time
import urllib.error
import urllib.request
from typing import Any

VN_TZ = dt.timezone(dt.timedelta(hours=7))
HEALTH_URL = os.getenv("RENDER_HEALTH_URL", "https://btc-sell-ai-bot.onrender.com/health").strip()
TG_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TG_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
STATE_FILE = pathlib.Path(os.getenv("WATCHDOG_STATE_FILE", "watchdog_state.json"))
MAX_NO_SCAN_MIN = float(os.getenv("WATCHDOG_MAX_NO_SCAN_MIN", "35"))
MAX_MISSED_M15_BARS = int(os.getenv("WATCHDOG_MAX_MISSED_M15_BARS", "2"))
COOLDOWN_SEC = int(os.getenv("WATCHDOG_ALERT_COOLDOWN_SEC", str(6 * 3600)))
DRY_RUN = os.getenv("WATCHDOG_DRY_RUN", "0").strip().lower() in ("1", "true", "yes")


def _fmt_vn(ts_ms: int | None) -> str:
    if not ts_ms:
        return "N/A"
    return dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=VN_TZ).strftime("%Y-%m-%d %H:%M:%S GMT+7")


def fetch_health_with_retry(url: str, attempts: int = 3) -> tuple[int | None, dict[str, Any] | None, str | None]:
    last_err = None
    last_code = None
    for i in range(1, attempts + 1):
        req = urllib.request.Request(url, headers={"User-Agent": "btc-sell-bot-external-watchdog/1.0"})
        try:
            with urllib.request.urlopen(req, timeout=25) as resp:
                code = resp.status
                raw = resp.read().decode("utf-8", errors="ignore")
                data = json.loads(raw)
                return code, data, None
        except urllib.error.HTTPError as e:
            last_code = e.code
            last_err = f"HTTP {e.code} ({e.reason})"
        except Exception as e:
            last_code = None
            last_err = f"{type(e).__name__}: {str(e)[:120]}"
        if i < attempts:
            time.sleep(10 * i)
    return last_code, None, last_err


def diagnose_health(now_ms: int, http_code: int | None, data: dict[str, Any] | None, err: str | None) -> dict[str, Any]:
    if http_code != 200 or not isinstance(data, dict) or not data.get("ok"):
        return {
            "healthy": False,
            "cause": "SCHEDULER_OR_RENDER_DOWN",
            "severity": "CRITICAL",
            "summary": f"Render /health lỗi sau 3 lần thử ({err or f'HTTP {http_code}'}).",
            "details": [
                f"HTTP status: {http_code}",
                f"Chi tiết lỗi: {err or 'invalid_json'}",
                "Khả năng cao: Render spin-down/502 hoặc tiến trình web bị crash.",
            ],
        }

    if data.get("standby") is True:
        return {
            "healthy": True,
            "cause": "STANDBY_MODE",
            "severity": "INFO",
            "summary": "Bot Render đang ở chế độ STANDBY (chuyển giao VPS).",
            "details": [],
        }

    issues: list[tuple[str, str]] = []
    details: list[str] = []

    # 1. Check last SCAN_COMPLETED timestamp (35-minute rule)
    last_comp_ms = data.get("last_scan_completed_ms") or data.get("last_cron_finished_ms")
    no_scan_min: float | None = None
    if not last_comp_ms:
        # Fallback: check auto_cron_by_tf scanned_at_ms
        tf_hb = data.get("auto_cron_by_tf") or {}
        scanned_vals = [int(v.get("scanned_at_ms") or 0) for v in tf_hb.values() if isinstance(v, dict)]
        last_comp_ms = max(scanned_vals) if scanned_vals and max(scanned_vals) > 0 else None

    if not last_comp_ms:
        issues.append(("NO_SCAN_COMPLETED_35M", "Chưa có bất kỳ bản ghi SCAN_COMPLETED nào kể từ khi Render khởi động."))
        details.append(f"Render started_vn: {data.get('started_vn')} | scan_logs_count: {data.get('scan_logs_count')}")
    else:
        no_scan_min = round((now_ms - int(last_comp_ms)) / 60_000.0, 1)
        if no_scan_min > MAX_NO_SCAN_MIN:
            issues.append((
                "NO_SCAN_COMPLETED_35M",
                f"Không có SCAN_COMPLETED trong {no_scan_min:.1f} phút (> ngưỡng {MAX_NO_SCAN_MIN:.0f} phút). Lỗi Scheduler hoặc Render không quét.",
            ))
            details.append(f"SCAN_COMPLETED gần nhất: {_fmt_vn(int(last_comp_ms))} (cách đây {no_scan_min:.1f}p)")

    # 2. Check M15 missed consecutive closed bars (>= 2 bars)
    expected_m15_ts = (now_ms // 900_000) * 900_000
    # Give a 4-minute grace window after a fresh M15 bar closes (cron fires at :02 + ~15s scan)
    grace_ms = 4 * 60_000
    effective_expected_m15 = expected_m15_ts if (now_ms - expected_m15_ts) >= grace_ms else (expected_m15_ts - 900_000)

    comp_by_tf = data.get("last_scan_completed_by_tf") or {}
    auto_by_tf = data.get("auto_cron_by_tf") or {}
    m15_info = comp_by_tf.get("15m") or auto_by_tf.get("15m") or {}
    m15_bar_ts = int(m15_info.get("candle_close_ts") or m15_info.get("bar_close_ts") or 0)
    if m15_bar_ts > 0:
        missed_m15 = int(max(0, (effective_expected_m15 - m15_bar_ts) // 900_000))
        if missed_m15 >= MAX_MISSED_M15_BARS:
            issues.append((
                "MISSED_2_M15_BARS",
                f"Bỏ lỡ {missed_m15} nến M15 liên tiếp (nến cuối quét: {_fmt_vn(m15_bar_ts)}, kỳ vọng: {_fmt_vn(effective_expected_m15)}).",
            ))
            details.append(f"M15 bar cuối: {_fmt_vn(m15_bar_ts)} | Kỳ vọng: {_fmt_vn(effective_expected_m15)} | Thiếu: {missed_m15} nến")

    # 3. Check Telegram delivery / State sync / API error
    blocked_sync = int(data.get("blocked_by_state_sync_count") or 0)
    if blocked_sync > 0:
        issues.append(("STATE_SYNC_BLOCKED", f"Cảnh báo SELL bị chặn {blocked_sync} lần do lỗi đồng bộ SQLite lên GitHub."))
        details.append(f"last_blocked_by_state_sync: {data.get('last_blocked_by_state_sync')}")

    non_sent = data.get("non_sent_dispatch_claims") or []
    stuck_tg = [c for c in non_sent if str(c.get("state") or "").upper() in ("UNCERTAIN", "FAILED_DEFINITE", "SENDING")]
    if stuck_tg:
        issues.append(("TELEGRAM_DELIVERY_ERROR", f"Có {len(stuck_tg)} lệnh gửi Telegram đang ở trạng thái lỗi/UNCERTAIN."))
        details.append(f"Claim gần nhất: {stuck_tg[0]}")

    last_err = data.get("last_error")
    if last_err:
        issues.append(("API_OR_APP_ERROR", f"Bot ghi nhận lỗi gần nhất: {str(last_err)[:180]}"))
        details.append(f"last_error: {str(last_err)[:180]}")

    if issues:
        cause = "+".join(dict.fromkeys(c for c, _ in issues))
        summary = " | ".join(msg for _, msg in issues)
        details.append(f"RAM hiện tại/đỉnh: {data.get('rss_current_mb')} / {data.get('rss_memory_mb')} MB | Matplotlib loaded: {(data.get('dashboard') or {}).get('matplotlib_loaded')}")
        return {
            "healthy": False,
            "cause": cause,
            "severity": "CRITICAL",
            "summary": summary,
            "details": details,
        }

    return {
        "healthy": True,
        "cause": "OK",
        "severity": "OK",
        "summary": f"Bot hoạt động bình thường. SCAN_COMPLETED cách đây {no_scan_min}p | M15 cuối: {_fmt_vn(m15_bar_ts)}.",
        "details": [
            f"SCAN_COMPLETED: {_fmt_vn(int(last_comp_ms)) if last_comp_ms else 'N/A'}",
            f"M15 bar: {_fmt_vn(m15_bar_ts)} | RAM: {data.get('rss_current_mb')}/{data.get('rss_memory_mb')} MB",
        ],
    }


def send_telegram(text: str) -> tuple[bool, str]:
    if DRY_RUN:
        print("[DRY_RUN] Telegram message:\n" + text)
        return True, "dry_run"
    if not TG_TOKEN or not TG_CHAT_ID:
        return False, "missing_tg_secrets"
    url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
    payload = json.dumps({
        "chat_id": TG_CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }).encode("utf-8")
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            body = json.loads(resp.read().decode("utf-8", errors="ignore"))
            return bool(resp.status == 200 and body.get("ok")), f"http_{resp.status}"
    except Exception as exc:
        safe = str(exc).replace(TG_TOKEN, "***REDACTED***")
        return False, f"{type(exc).__name__}: {safe[:160]}"


def load_state() -> dict[str, Any]:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"status": "HEALTHY", "last_cause": None, "last_alert_ts": 0, "incident_started_ts": 0}


def save_state(st: dict[str, Any]) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(st, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def main() -> int:
    now_s = int(time.time())
    now_ms = now_s * 1000
    now_vn = _fmt_vn(now_ms)

    http_code, data, err = fetch_health_with_retry(HEALTH_URL, attempts=3)
    diag = diagnose_health(now_ms, http_code, data, err)
    prev = load_state()

    action = "NOOP"
    tg_result = None

    if not diag["healthy"]:
        prev_status = prev.get("status", "HEALTHY")
        prev_cause = prev.get("last_cause")
        last_alert_ts = int(prev.get("last_alert_ts") or 0)
        should_alert = (
            prev_status != "UNHEALTHY"
            or prev_cause != diag["cause"]
            or (now_s - last_alert_ts) >= COOLDOWN_SEC
        )
        if should_alert:
            lines = [
                "🚨 <b>CẢNH BÁO SỨC KHỎE BOT BTC SELL (WATCHDOG ĐỘC LẬP)</b>",
                f"⏱ <b>Thời điểm:</b> <code>{now_vn}</code>",
                f"🔎 <b>Phân loại lỗi:</b> <code>{diag['cause']}</code>",
                f"📌 <b>Tóm tắt:</b> {diag['summary']}",
            ]
            if diag["details"]:
                lines.append("")
                lines.append("<b>Chi tiết chẩn đoán:</b>")
                for d in diag["details"][:6]:
                    lines.append(f"• <code>{d}</code>")
            lines.append("")
            lines.append("🛡️ <i>Watchdog chạy độc lập ngoài Render; sẽ tự báo khi hệ thống phục hồi (chống spam 6h).</i>")
            ok_tg, tg_result = send_telegram("\n".join(lines))
            action = "ALERT_SENT" if ok_tg else f"ALERT_FAILED:{tg_result}"
            prev["status"] = "UNHEALTHY"
            prev["last_cause"] = diag["cause"]
            prev["last_alert_ts"] = now_s if ok_tg else last_alert_ts
            if not prev.get("incident_started_ts"):
                prev["incident_started_ts"] = now_s
        else:
            action = "ALERT_SUPPRESSED_COOLDOWN"
            prev["status"] = "UNHEALTHY"
    else:
        if prev.get("status") == "UNHEALTHY":
            downtime_min = round((now_s - int(prev.get("incident_started_ts") or now_s)) / 60.0, 1)
            lines = [
                "✅ <b>HỆ THỐNG BOT BTC SELL ĐÃ PHỤC HỒI (WATCHDOG ĐỘC LẬP)</b>",
                f"⏱ <b>Thời điểm phục hồi:</b> <code>{now_vn}</code>",
                f"⏳ <b>Thời gian gián đoạn ước tính:</b> <code>{downtime_min} phút</code> (lỗi trước: <code>{prev.get('last_cause')}</code>)",
                f"📊 <b>Trạng thái hiện tại:</b> {diag['summary']}",
            ]
            ok_tg, tg_result = send_telegram("\n".join(lines))
            action = "RECOVERY_SENT" if ok_tg else f"RECOVERY_FAILED:{tg_result}"
        prev["status"] = "HEALTHY"
        prev["last_cause"] = None
        prev["incident_started_ts"] = 0

    prev["last_check_ts"] = now_s
    prev["last_check_vn"] = now_vn
    prev["last_http"] = http_code
    prev["last_healthy"] = diag["healthy"]
    prev["last_action"] = action
    save_state(prev)

    print(json.dumps({
        "checked_vn": now_vn,
        "http_code": http_code,
        "healthy": diag["healthy"],
        "cause": diag["cause"],
        "summary": diag["summary"],
        "action": action,
        "tg_result": tg_result,
    }, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
