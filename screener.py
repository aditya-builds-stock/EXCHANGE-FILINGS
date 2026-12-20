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

RUN_MINUTES = int(os.environ.get("RUN_MINUTES", "178"))
BSE_POLL_SECONDS = float(os.environ.get("BSE_POLL_SECONDS", "3.0"))
NSE_POLL_SECONDS = float(os.environ.get("NSE_POLL_SECONDS", "5.0"))

STATE_FILE = "state.json"
DEDUP_WINDOW_SECONDS = 48 * 3600       # 48-hour cross-exchange dedup window
MAX_LIVE_AGE_SECONDS = 600             # Ignore filings older than 10 min on cold start
NSE_COOKIE_TTL_SECONDS = 720           # Proactively refresh NSE cookies every 12 min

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

# ================= SHARED STATE =================
stop_event = threading.Event()
state_lock = threading.Lock()
alert_queue: queue.Queue = queue.Queue()

seen_ids: dict[str, float] = {}        # {"bse:12345": epoch_ts}
seen_dedup: dict[str, float] = {}      # {"himadrispecia|ORDER": epoch_ts}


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
    """Thread-safe atomic check & mark. Returns True only for the first exchange to report."""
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
) -> None:
    # Fast lock-free pre-check on raw ID
    if raw_id in seen_ids:
        return

    # Skip stale filings on cold start (still mark seen so we never re-check)
    if filing_dt is not None:
        age_sec = (now_ist() - filing_dt).total_seconds()
        if age_sec > MAX_LIVE_AGE_SECONDS:
            with state_lock:
                seen_ids[raw_id] = time.time()
            return

    category = match_filing(company, symbol, subject)
    if not category:
        with state_lock:
            seen_ids[raw_id] = time.time()
        return

    if not claim_if_new(raw_id, company, category):
        return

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


# ================= WORKER 1: BSE FAST LANE =================
def bse_worker() -> None:
    session = cf_requests.Session(impersonate="chrome")
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://www.bseindia.com/",
        "Origin": "https://www.bseindia.com",
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Pragma": "no-cache",
    }
    url = "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
    print("[BSE] Worker started.")

    while not stop_event.is_set():
        loop_start = time.monotonic()
        try:
            today = now_ist().strftime("%Y%m%d")
            params = {
                "pageno": "1",
                "strCat": "-1",
                "strPrevDate": today,
                "strScrip": "",
                "strSearch": "P",
                "strToDate": today,
                "strType": "C",
                "subcategory": "-1",
            }
            resp = session.get(url, params=params, headers=headers, timeout=4.0)
            if resp.status_code == 200:
                rows = resp.json().get("Table") or []
                for row in rows[:30]:
                    news_id = str(row.get("NEWSID", "")).strip()
                    if not news_id:
                        continue
                    company = (row.get("SLONGNAME") or "Unknown").strip()
                    scrip = str(row.get("SCRIP_CD") or "").strip()
                    headline = (row.get("HEADLINE") or "").strip()
                    newssub = (row.get("NEWSSUB") or "").strip()
                    subject = f"{newssub} — {headline}" if headline and headline not in newssub else (newssub or headline)
                    att = (row.get("ATTACHMENTNAME") or "").strip()
                    pdf_url = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}" if att else ""
                    filing_dt = parse_bse_time(row.get("NEWS_DT") or row.get("DT_TM") or "")
                    process_candidate("BSE", f"bse:{news_id}", company, scrip, subject, pdf_url, filing_dt)
            else:
                print(f"[BSE] HTTP {resp.status_code}")
        except Exception as e:
            print(f"[BSE] Poll error: {e}")

        elapsed = time.monotonic() - loop_start
        wait_time = max(0.2, BSE_POLL_SECONDS - elapsed)
        stop_event.wait(wait_time)

    session.close()


# ================= WORKER 2: NSE PARALLEL LANE =================
def nse_worker() -> None:
    session = cf_requests.Session(impersonate="chrome")
    base_headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
        "Cache-Control": "no-cache, no-store, must-revalidate",
        "Pragma": "no-cache",
    }
    api_url = "https://www.nseindia.com/api/corporate-announcements?index=equities"
    last_cookie_refresh = 0.0
    backoff = NSE_POLL_SECONDS

    def refresh_cookies() -> bool:
        nonlocal last_cookie_refresh
        try:
            session.get("https://www.nseindia.com/", headers={"Accept": "text/html"}, timeout=6.0)
            session.get(
                "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
                headers={"Accept": "text/html"},
                timeout=6.0,
            )
            last_cookie_refresh = time.monotonic()
            return True
        except Exception as e:
            print(f"[NSE] Cookie warmup failed: {e}")
            return False

    print("[NSE] Worker started.")
    refresh_cookies()

    while not stop_event.is_set():
        loop_start = time.monotonic()
        if time.monotonic() - last_cookie_refresh > NSE_COOKIE_TTL_SECONDS:
            refresh_cookies()

        try:
            resp = session.get(api_url, headers=base_headers, timeout=5.0)
            if resp.status_code == 200:
                backoff = NSE_POLL_SECONDS
                rows = resp.json()
                if isinstance(rows, list):
                    for row in rows[:30]:
                        seq_id = str(row.get("seq_id") or row.get("an_dt") or "").strip()
                        symbol = (row.get("symbol") or "").strip()
                        if not seq_id:
                            continue
                        company = (row.get("sm_name") or symbol or "Unknown").strip()
                        desc = (row.get("desc") or "").strip()
                        att_text = (row.get("attchmntText") or "").strip()
                        subject = f"{desc} — {att_text}" if att_text and att_text != desc else (desc or att_text)
                        pdf_url = (row.get("attchmntFile") or "").strip()
                        filing_dt = parse_nse_time(row.get("sort_date") or row.get("an_dt") or "")
                        process_candidate("NSE", f"nse:{symbol}:{seq_id}", company, symbol, subject, pdf_url, filing_dt)
            elif resp.status_code in (401, 403):
                print(f"[NSE] HTTP {resp.status_code} — refreshing cookies (BSE unaffected).")
                refresh_cookies()
                backoff = min(backoff * 1.5, 30.0)
            else:
                print(f"[NSE] HTTP {resp.status_code}")
                backoff = min(backoff * 1.5, 30.0)
        except Exception as e:
            print(f"[NSE] Poll error: {e}")
            backoff = min(backoff * 1.5, 30.0)

        elapsed = time.monotonic() - loop_start
        wait_time = max(0.5, backoff - elapsed)
        stop_event.wait(wait_time)

    session.close()


# ================= WORKER 3: INSTANT TELEGRAM DISPATCHER =================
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

            time_line = ""
            if item["filing_dt"]:
                delay = max(0.0, (now_ist() - item["filing_dt"]).total_seconds())
                time_line = f"\n🕒 <b>Filed:</b> {item['filing_dt'].strftime('%H:%M:%S')} IST  |  ⚡ <b>Delay:</b> {delay:.1f}s"

            pdf_line = f"\n📄 <a href=\"{html.escape(item['pdf_url'])}\">Open Official PDF</a>" if item["pdf_url"] else ""

            msg = (
                f"<b>{badge}</b>  [{exch}]\n"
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
                print(f"[DRY RUN] [{exch}] {item['category']} | {item['company']} | {item['subject'][:80]}")

            # Fast local SSD write (never blocks BSE/NSE pollers)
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
    end_time = time.monotonic() + (RUN_MINUTES * 60)
    print(
        f"[SYS] Dual-Exchange Fast Screener LIVE at {now_ist().strftime('%H:%M:%S IST')} "
        f"| Duration: {RUN_MINUTES}m | BSE: {BSE_POLL_SECONDS}s | NSE: {NSE_POLL_SECONDS}s"
    )

    threads = [
        threading.Thread(target=telegram_worker, name="tg", daemon=False),
        threading.Thread(target=bse_worker, name="bse", daemon=True),
        threading.Thread(target=nse_worker, name="nse", daemon=True),
    ]
    for t in threads:
        t.start()

    try:
        while not stop_event.is_set() and time.monotonic() < end_time:
            stop_event.wait(2.0)
    finally:
        stop_event.set()
        alert_queue.join()
        save_state()
        print(f"[SYS] Clean shutdown complete at {now_ist().strftime('%H:%M:%S IST')}.")


if __name__ == "__main__":
    main()
