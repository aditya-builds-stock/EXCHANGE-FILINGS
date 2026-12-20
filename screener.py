import html
import json
import os
import queue
import re
import signal
import threading
import time
from datetime import datetime, timedelta, timezone
from curl_cffi import requests as cf_requests

# ================= CONFIGURATION =================
IST = timezone(timedelta(hours=5, minutes=30))

TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

MODE = os.environ.get("MODE", "live").strip().lower()  # "live" or "sweep"
RUN_MINUTES = int(os.environ.get("RUN_MINUTES", "299"))
BSE_POLL_SECONDS = float(os.environ.get("BSE_POLL_SECONDS", "1.5"))
NSE_POLL_SECONDS = float(os.environ.get("NSE_POLL_SECONDS", "3.5"))

# Default lookback: 10 min in live mode (covers 11 AM handoff), 3 hours in evening sweep mode
DEFAULT_MAX_AGE = 10800 if MODE == "sweep" else 600
MAX_AGE_SECONDS = int(os.environ.get("MAX_AGE_SECONDS", str(DEFAULT_MAX_AGE)))

STATE_FILE = "state.json"
DEDUP_WINDOW_SECONDS = 48 * 3600       # 48-hour cross-exchange dedup window
NSE_COOKIE_TTL_SECONDS = 720           # Refresh NSE cookies every 12 min
SWEEP_MAX_BSE_PAGES = 5                # Paginate deeper during 2-hour evening sweeps

# Add stock symbols or company name fragments (UPPERCASE) to bypass keyword filter
VIP_WATCHLIST = {
    # "HSCL",
    # "PSPPROJECT",
    # "PATANJALI",
}

# ================= KEYWORD RULES =================
CATALYST_PATTERNS = {
    "BUYBACK": re.compile(
        r"\b(buyback|buy-back|buy\s+back)\b", re.I
    ),
    "BONUS_SPLIT": re.compile(
        r"\b(bonus\s+issue|bonus\s+share|issue\s+of\s+bonus|stock\s+split|sub-division|subdivision\s+of)\b", re.I
    ),
    "DIVIDEND": re.compile(
        r"\b(special\s+dividend)\b", re.I
    ),
    "DELISTING": re.compile(
        r"\b(delisting|delist)\b", re.I
    ),
    "ORDER": re.compile(
        r"\b(award\s+of\s+order|bagged\s+(?:an?\s+)?order|work\s+order|letter\s+of\s+award|"
        r"letter\s+of\s+intent|contract\s+awarded|l1\s+bidder|l-1\s+bidder|"
        r"received\s+(?:an?\s+)?order|receipt\s+of\s+(?:an?\s+)?order|order\s+worth|mega\s+order|purchase\s+order)\b", re.I
    ),
    "M_AND_A": re.compile(
        r"\b(demerger|merger|amalgamation|acquisition|open\s+offer|slump\s+sale)\b", re.I
    ),
    "CAPEX": re.compile(
        r"\b(commercial\s+production|capacity\s+expansion|commissioning\s+of)\b", re.I
    ),
}

NOISE_PATTERN = re.compile(
    r"\b(newspaper\s+publication|newspaper\s+clipping|closure\s+of\s+trading\s+window|"
    r"loss\s+of\s+share\s+certificate|duplicate\s+share\s+certificate|intimation\s+of\s+loss|"
    r"transcript\s+of\s+earnings|audio\s+recording)\b", re.I
)

CATEGORY_BADGE = {
    "BUYBACK": "💰 BUYBACK",
    "BONUS_SPLIT": "🎁 BONUS / SPLIT",
    "DIVIDEND": "💵 SPECIAL DIVIDEND",
    "DELISTING": "🚪 DELISTING",
    "ORDER": "🏗️ ORDER WIN",
    "M_AND_A": "🤝 M&A / DEMERGER",
    "CAPEX": "🏭 CAPEX / EXPANSION",
    "VIP": "⭐ VIP WATCHLIST",
}

BSE_URL = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
BSE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.bseindia.com/",
    "Origin": "https://www.bseindia.com",
    "Cache-Control": "no-cache, no-store, must-revalidate",
    "Pragma": "no-cache",
}

NSE_API_URL = "https://www.nseindia.com/api/corporate-announcements?index=equities"
NSE_HEADERS = {
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
    "Cache-Control": "no-cache, no-store, must-revalidate",
    "Pragma": "no-cache",
}

# ================= SHARED STATE =================
stop_event = threading.Event()
state_lock = threading.Lock()
alert_queue: queue.Queue = queue.Queue()

seen_ids: dict[str, float] = {}
seen_dedup: dict[str, float] = {}


def now_ist() -> datetime:
    return datetime.now(IST)


def normalize_company(name: str) -> str:
    cleaned = re.sub(
        r"\b(LIMITED|LTD|INDIA|CORPORATION|CORP|INDUSTRIES|IND|PRIVATE|PVT|THE)\b",
        "",
        name.upper(),
    )
    cleaned = re.sub(r"[^A-Z0-9]", "", cleaned)
    return cleaned[:16]


def load_state() -> None:
    if not os.path.exists(STATE_FILE):
        return
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        cutoff = time.time() - DEDUP_WINDOW_SECONDS
        with state_lock:
            for k, ts in data.get("seen_ids", {}).items():
                if ts >= cutoff:
                    seen_ids[k] = ts
            for k, ts in data.get("seen_dedup", {}).items():
                if ts >= cutoff:
                    seen_dedup[k] = ts
        print(f"[STATE] Loaded {len(seen_ids)} IDs and {len(seen_dedup)} dedup keys.")
    except Exception as e:
        print(f"[STATE] Load failed (starting clean): {e}")


def save_state() -> None:
    cutoff = time.time() - DEDUP_WINDOW_SECONDS
    with state_lock:
        payload = {
            "updated_ist": now_ist().strftime("%Y-%m-%d %H:%M:%S"),
            "seen_ids": {k: v for k, v in seen_ids.items() if v >= cutoff},
            "seen_dedup": {k: v for k, v in seen_dedup.items() if v >= cutoff},
        }
    tmp = f"{STATE_FILE}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp, STATE_FILE)
    except Exception as e:
        print(f"[STATE] Save error: {e}")


def match_filing(company: str, symbol: str, text: str) -> str | None:
    if NOISE_PATTERN.search(text):
        return None
    for category, pattern in CATALYST_PATTERNS.items():
        if pattern.search(text):
            return category
    upper_ident = f"{symbol} {company}".upper()
    if any(vip in upper_ident for vip in VIP_WATCHLIST):
        return "VIP"
    return None


def claim_if_new(raw_id: str, company: str, category: str) -> bool:
    now_ts = time.time()
    dedup_key = f"{normalize_company(company)}|{category}"
    with state_lock:
        if raw_id in seen_ids:
            return False
        prev_ts = seen_dedup.get(dedup_key)
        if prev_ts and (now_ts - prev_ts) < DEDUP_WINDOW_SECONDS:
            seen_ids[raw_id] = now_ts
            return False
        seen_ids[raw_id] = now_ts
        seen_dedup[dedup_key] = now_ts
        return True


def parse_bse_time(dt_str: str) -> datetime | None:
    if not dt_str:
        return None
    clean = dt_str.strip().split(".")[0]
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%d-%m-%Y %H:%M:%S", "%d/%m/%Y %H:%M:%S"):
        try:
            return datetime.strptime(clean, fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def parse_nse_time(dt_str: str) -> datetime | None:
    if not dt_str:
        return None
    clean = dt_str.strip()
    for fmt in ("%Y-%m-%d %H:%M:%S", "%d-%b-%Y %H:%M:%S"):
        try:
            return datetime.strptime(clean, fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def process_candidate(
    exchange: str,
    raw_id: str,
    company: str,
    symbol: str,
    subject: str,
    pdf_url: str,
    filing_dt: datetime | None,
) -> str:
    """Returns 'seen', 'stale', 'ignored', or 'queued'."""
    if raw_id in seen_ids:
        return "seen"

    if filing_dt is not None:
        age_sec = (now_ist() - filing_dt).total_seconds()
        if age_sec > MAX_AGE_SECONDS:
            with state_lock:
                seen_ids[raw_id] = time.time()
            return "stale"

    category = match_filing(company, symbol, subject)
    if not category:
        with state_lock:
            seen_ids[raw_id] = time.time()
        return "ignored"

    if not claim_if_new(raw_id, company, category):
        return "seen"

    alert_queue.put(
        {
            "exchange": exchange,
            "category": category,
            "company": company,
            "symbol": symbol,
            "subject": subject,
            "pdf_url": pdf_url,
            "filing_dt": filing_dt,
            "detected_dt": now_ist(),
        }
    )
    return "queued"


def handle_bse_rows(rows: list[dict]) -> bool:
    """Processes BSE rows. Returns True if we hit stale filings (safe to stop paginating)."""
    hit_stale = False
    for row in rows:
        news_id = str(row.get("NEWSID", "")).strip()
        if not news_id:
            continue
        company = (row.get("SLONGNAME") or "Unknown").strip()
        scrip = str(row.get("SCRIP_CD") or "").strip()
        headline = (row.get("HEADLINE") or "").strip()
        newssub = (row.get("NEWSSUB") or "").strip()
        subject = (
            f"{newssub} — {headline}"
            if headline and headline not in newssub
            else (newssub or headline)
        )
        att = (row.get("ATTACHMENTNAME") or "").strip()
        pdf_url = (
            f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}"
            if att
            else ""
        )
        filing_dt = parse_bse_time(row.get("NEWS_DT") or row.get("DT_TM") or "")
        status = process_candidate(
            "BSE", f"bse:{news_id}", company, scrip, subject, pdf_url, filing_dt
        )
        if status == "stale":
            hit_stale = True
    return hit_stale


def handle_nse_rows(rows: list[dict]) -> None:
    for row in rows:
        seq_id = str(row.get("seq_id") or row.get("an_dt") or "").strip()
        symbol = (row.get("symbol") or "").strip()
        if not seq_id:
            continue
        company = (row.get("sm_name") or symbol or "Unknown").strip()
        desc = (row.get("desc") or "").strip()
        att_text = (row.get("attchmntText") or "").strip()
        subject = (
            f"{desc} — {att_text}"
            if att_text and att_text != desc
            else (desc or att_text)
        )
        pdf_url = (row.get("attchmntFile") or "").strip()
        filing_dt = parse_nse_time(row.get("sort_date") or row.get("an_dt") or "")
        process_candidate(
            "NSE", f"nse:{symbol}:{seq_id}", company, symbol, subject, pdf_url, filing_dt
        )


def bse_params(page: int) -> dict:
    today = now_ist().strftime("%Y%m%d")
    return {
        "pageno": str(page),
        "strCat": "-1",
        "strPrevDate": today,
        "strScrip": "",
        "strSearch": "P",
        "strToDate": today,
        "strType": "C",
        "subcategory": "-1",
    }


def warmup_nse(session: cf_requests.Session) -> bool:
    try:
        session.get("https://www.nseindia.com/", headers={"Accept": "text/html"}, timeout=6.0)
        session.get(
            "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
            headers={"Accept": "text/html"},
            timeout=6.0,
        )
        return True
    except Exception as e:
        print(f"[NSE] Cookie warmup failed: {e}")
        return False


# ================= LIVE MODE WORKERS =================
def bse_live_worker() -> None:
    session = cf_requests.Session(impersonate="chrome")
    backoff = BSE_POLL_SECONDS
    print(f"[BSE] Live worker started (every {BSE_POLL_SECONDS}s).")

    while not stop_event.is_set():
        loop_start = time.monotonic()
        try:
            resp = session.get(BSE_URL, params=bse_params(1), headers=BSE_HEADERS, timeout=4.0)
            if resp.status_code == 200:
                backoff = BSE_POLL_SECONDS
                rows = resp.json().get("Table") or []
                handle_bse_rows(rows[:30])
            else:
                print(f"[BSE] HTTP {resp.status_code} — backing off briefly.")
                backoff = min(backoff * 1.5, 15.0)
        except Exception as e:
            print(f"[BSE] Poll error: {e}")
            backoff = min(backoff * 1.5, 15.0)

        elapsed = time.monotonic() - loop_start
        stop_event.wait(max(0.15, backoff - elapsed))

    session.close()


def nse_live_worker() -> None:
    session = cf_requests.Session(impersonate="chrome")
    backoff = NSE_POLL_SECONDS
    print(f"[NSE] Live worker started (every {NSE_POLL_SECONDS}s).")
    warmup_nse(session)
    last_cookie_refresh = time.monotonic()

    while not stop_event.is_set():
        loop_start = time.monotonic()
        if time.monotonic() - last_cookie_refresh > NSE_COOKIE_TTL_SECONDS:
            warmup_nse(session)
            last_cookie_refresh = time.monotonic()

        try:
            resp = session.get(NSE_API_URL, headers=NSE_HEADERS, timeout=5.0)
            if resp.status_code == 200:
                backoff = NSE_POLL_SECONDS
                rows = resp.json()
                if isinstance(rows, list):
                    handle_nse_rows(rows[:40])
            elif resp.status_code in (401, 403):
                print(f"[NSE] HTTP {resp.status_code} — refreshing cookies (BSE unaffected).")
                warmup_nse(session)
                last_cookie_refresh = time.monotonic()
                backoff = min(backoff * 1.5, 30.0)
            else:
                print(f"[NSE] HTTP {resp.status_code}")
                backoff = min(backoff * 1.5, 30.0)
        except Exception as e:
            print(f"[NSE] Poll error: {e}")
            backoff = min(backoff * 1.5, 30.0)

        elapsed = time.monotonic() - loop_start
        stop_event.wait(max(0.5, backoff - elapsed))

    session.close()


# ================= EVENING SWEEP WORKERS =================
def bse_sweep_once() -> None:
    session = cf_requests.Session(impersonate="chrome")
    try:
        for page in range(1, SWEEP_MAX_BSE_PAGES + 1):
            resp = session.get(BSE_URL, params=bse_params(page), headers=BSE_HEADERS, timeout=6.0)
            if resp.status_code != 200:
                print(f"[BSE SWEEP] Page {page} HTTP {resp.status_code}")
                break
            rows = resp.json().get("Table") or []
            if not rows:
                break
            hit_stale = handle_bse_rows(rows)
            if hit_stale:
                break
        print("[BSE SWEEP] Completed.")
    except Exception as e:
        print(f"[BSE SWEEP] Error: {e}")
    finally:
        session.close()


def nse_sweep_once() -> None:
    session = cf_requests.Session(impersonate="chrome")
    try:
        warmup_nse(session)
        for attempt in range(2):
            resp = session.get(NSE_API_URL, headers=NSE_HEADERS, timeout=8.0)
            if resp.status_code == 200:
                rows = resp.json()
                if isinstance(rows, list):
                    handle_nse_rows(rows)
                print(f"[NSE SWEEP] Completed ({len(rows) if isinstance(rows, list) else 0} rows scanned).")
                break
            if attempt == 0 and resp.status_code in (401, 403):
                warmup_nse(session)
                time.sleep(1.5)
            else:
                print(f"[NSE SWEEP] HTTP {resp.status_code}")
    except Exception as e:
        print(f"[NSE SWEEP] Error: {e}")
    finally:
        session.close()


# ================= INSTANT TELEGRAM DISPATCHER =================
def telegram_worker() -> None:
    session = cf_requests.Session()
    tg_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    while not stop_event.is_set() or not alert_queue.empty():
        try:
            item = alert_queue.get(timeout=1.0)
        except queue.Empty:
            continue

        try:
            badge = CATEGORY_BADGE.get(item["category"], item["category"])
            comp = html.escape(item["company"])
            sym = html.escape(item["symbol"])
            subj = html.escape(item["subject"][:500])
            exch = item["exchange"]
            mode_tag = " [SWEEP]" if MODE == "sweep" else ""

            time_line = ""
            if item["filing_dt"]:
                delay = max(0.0, (now_ist() - item["filing_dt"]).total_seconds())
                delay_str = f"{delay:.1f}s" if delay < 120 else f"{delay / 60:.1f}m"
                time_line = (
                    f"\n🕒 <b>Filed:</b> {item['filing_dt'].strftime('%H:%M:%S')} IST  |  "
                    f"⚡ <b>Delay:</b> {delay_str}"
                )

            pdf_line = (
                f"\n📄 <a href=\"{html.escape(item['pdf_url'])}\">Open Official PDF</a>"
                if item["pdf_url"]
                else ""
            )

            msg = (
                f"<b>{badge}</b>  [{exch}]{mode_tag}\n"
                f"🏢 <b>{comp}</b> (<code>{sym}</code>)\n"
                f"📝 {subj}"
                f"{time_line}"
                f"{pdf_line}"
            )

            if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
                r = session.post(
                    tg_url,
                    json={
                        "chat_id": TELEGRAM_CHAT_ID,
                        "text": msg,
                        "parse_mode": "HTML",
                        "disable_web_page_preview": True,
                    },
                    timeout=5.0,
                )
                if r.status_code != 200:
                    print(f"[TG] Failed ({r.status_code}): {r.text}")
                else:
                    print(f"[ALERT SENT] [{exch}] {item['category']} | {item['company']}")
            else:
                print(f"[DRY RUN] [{exch}] {item['category']} | {item['company']}")

            save_state()
        except Exception as e:
            print(f"[TG] Error: {e}")
        finally:
            alert_queue.task_done()

    session.close()


# ================= MAIN =================
def handle_signal(signum, frame):
    print(f"[SYS] Signal {signum} received — shutting down cleanly.")
    stop_event.set()


def main() -> None:
    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    load_state()
    tg_thread = threading.Thread(target=telegram_worker, name="tg", daemon=False)
    tg_thread.start()

    try:
        if MODE == "sweep":
            print(f"[SYS] Evening SWEEP started at {now_ist().strftime('%H:%M:%S IST')} (lookback: {MAX_AGE_SECONDS // 60}m)")
            bse_t = threading.Thread(target=bse_sweep_once, name="bse-sweep")
            nse_t = threading.Thread(target=nse_sweep_once, name="nse-sweep")
            bse_t.start()
            nse_t.start()
            bse_t.join()
            nse_t.join()
        else:
            end_time = time.monotonic() + (RUN_MINUTES * 60)
            print(
                f"[SYS] LIVE Fast Screener started at {now_ist().strftime('%H:%M:%S IST')} "
                f"| Duration: {RUN_MINUTES}m | BSE: {BSE_POLL_SECONDS}s | NSE: {NSE_POLL_SECONDS}s"
            )
            bse_t = threading.Thread(target=bse_live_worker, name="bse-live", daemon=True)
            nse_t = threading.Thread(target=nse_live_worker, name="nse-live", daemon=True)
            bse_t.start()
            nse_t.start()
            while not stop_event.is_set() and time.monotonic() < end_time:
                stop_event.wait(2.0)
    finally:
        stop_event.set()
        alert_queue.join()
        tg_thread.join(timeout=10.0)
        save_state()
        print(f"[SYS] Clean shutdown complete at {now_ist().strftime('%H:%M:%S IST')}.")


if __name__ == "__main__":
    main()
