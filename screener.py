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
SEND_STARTUP_PING = os.environ.get("SEND_STARTUP_PING", "true").lower() == "true"

DEFAULT_MAX_AGE = 10800 if MODE == "sweep" else 600
MAX_AGE_SECONDS = int(os.environ.get("MAX_AGE_SECONDS", str(DEFAULT_MAX_AGE)))

STATE_FILE = "state.json"
DEDUP_WINDOW_SECONDS = 48 * 3600       # 48-hour cross-exchange dedup window
NSE_COOKIE_TTL_SECONDS = 720           # Refresh NSE cookies every 12 min
HEARTBEAT_SECONDS = 1800               # Log health stats every 30 min
SWEEP_MAX_BSE_PAGES = 5                # Paginate deeper during evening sweeps

# Add stock symbols or company name fragments (UPPERCASE) to bypass keyword filter
VIP_WATCHLIST = {
    # "AZAD",
    # "HSCL",
    # "PSPPROJECT",
}

# ================= BOARD MEETING DETECTION =================
BOARD_MEET_INTIMATION_PATTERN = re.compile(
    r"\b("
    r"board\s+meeting\s+intimation|intimation\s+of\s+board\s+meeting|"
    r"prior\s+intimation.{0,30}board\s+meeting|"
    r"meeting\s+of\s+the\s+board\s+of\s+directors.{0,30}(?:scheduled|to\s+be\s+held|convened)|"
    r"board\s+meeting.{0,25}(?:scheduled|to\s+be\s+held|convened|on\s+\d)"
    r")\b", re.I
)

BOARD_MEET_OUTCOME_PATTERN = re.compile(
    r"\b(outcome\s+of\s+(?:the\s+)?board\s+meeting|proceedings\s+of\s+(?:the\s+)?board\s+meeting)\b", re.I
)

# Catalysts where a Board Meeting Intimation is a prime pre-event run-up play
BOARD_MEET_CATALYSTS = {
    "BUYBACK",
    "BONUS_SPLIT",
    "DIVIDEND",
    "DELISTING",
    "FUNDRAISE",
    "M_AND_A",
}

# Extracts dates like "29 Dec 2026", "29th December, 2026", "December 29, 2026", "29/12/2026", "29-12-2026"
MEETING_DATE_PATTERN = re.compile(
    r"\b("
    r"(?:0?[1-9]|[12]\d|3[01])(?:st|nd|rd|th)?\s+"
    r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
    r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
    r",?\s+20\d{2}"
    r"|"
    r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|Jun(?:e)?|"
    r"Jul(?:y)?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)"
    r"\s+(?:0?[1-9]|[12]\d|3[01])(?:st|nd|rd|th)?,?\s+20\d{2}"
    r"|"
    r"(?:0?[1-9]|[12]\d|3[01])[-/.](?:0?[1-9]|1[0-2])[-/.]20\d{2}"
    r")\b", re.I
)

# ================= KEYWORD RULES =================
CATALYST_PATTERNS = {
    "BUYBACK": re.compile(
        r"\b(buyback|buy-back|buy\s+back)\b", re.I
    ),
    "BONUS_SPLIT": re.compile(
        r"\b(bonus\s+issue|bonus\s+shares|issue\s+of\s+bonus|stock\s+split|sub-division|subdivision\s+of)\b", re.I
    ),
    "DIVIDEND": re.compile(
        r"\b(special\s+dividend)\b", re.I
    ),
    "DELISTING": re.compile(
        r"\b(delisting|delist)\b", re.I
    ),
    "ORDER": re.compile(
        r"\b("
        r"award\s+of\s+(?:order|contract)|receipt\s+of\s+(?:order|contract)|"
        r"(?:bagging|receiving|securing|winning).{0,25}(?:order|contract|deal)|"
        r"(?:bagged|bags|received|receives|secured|secures|won|wins)\s+(?:an?\s+|new\s+|major\s+|prestigious\s+|export\s+)?(?:order|contract|deal|tender|project)|"
        r"work\s+order|purchase\s+order|mega\s+order|repeat\s+order|export\s+(?:order|contract)|new\s+order|sub[\s-]+contract|order\s+worth|"
        r"letter\s+of\s+(?:award|intent|acceptance)|"
        r"contract\s+(?:awarded|extension|worth|value|signed)|"
        r"l1\s+bidder|l-1\s+bidder|lowest\s+bidder|empanelment|consortium|"
        r"long[\s-]+term\s+(?:supply\s+)?(?:agreement|contract)|"
        r"(?:supply|master|framework|manufacturing|offtake)\s+agreement|"
        r"signed\s+(?:an?\s+)?(?:amendment|agreement|contract|mou|pact|deal)|"
        r"agreements?,?\s+contracts?,?\s+arrangements?|"
        r"memorandum\s+of\s+understanding|mou|joint\s+venture"
        r")\b", re.I
    ),
    "APPROVAL": re.compile(
        r"\b("
        r"usfda|us\s+fda|anda\s+approval|establishment\s+inspection\s+report|zero\s+observations|"
        r"(?:dcgi|cdsco|ema|dgca)\s+approval|"
        r"patent\s+granted|grant\s+of\s+patent|"
        r"pli\s+scheme|production\s+linked\s+incentive|"
        r"industrial\s+licen[cs]e|defence\s+licen[cs]e"
        r")\b", re.I
    ),
    "FUNDRAISE": re.compile(
        r"\b("
        r"preferential\s+(?:issue|allotment|basis)|"
        r"qualified\s+institutional\s+placement|\bqip\b|"
        r"convertible\s+warrants|rights\s+issue|strategic\s+investment"
        r")\b", re.I
    ),
    "M_AND_A": re.compile(
        r"\b("
        r"demerger|merger|amalgamation|scheme\s+of\s+arrangement|"
        r"open\s+offer|takeover|slump\s+sale|divestment"
        r")\b", re.I
    ),
    "CAPEX": re.compile(
        r"\b("
        r"commercial\s+(?:production|operations)|capacity\s+expansion|commissioning\s+of|"
        r"greenfield|brownfield|new\s+(?:plant|manufacturing\s+facility)|"
        r"launch\s+of\s+new\s+product"
        r")\b", re.I
    ),
    "TURNAROUND": re.compile(
        r"\b("
        r"debt[\s-]+free|one\s+time\s+settlement|\bots\s+with\b|"
        r"credit\s+rating\s+upgrad|rating\s+upgraded|upgradation\s+of\s+credit\s+rating|"
        r"resolution\s+plan\s+approved|revocation\s+of\s+suspension"
        r")\b", re.I
    ),
}

NOISE_PATTERN = re.compile(
    r"(?:\b(?:"
    r"newspaper\s+publication|newspaper\s+clipping|closure\s+of\s+trading\s+window|"
    r"loss\s+of\s+share\s+certificate|duplicate\s+share\s+certificate|intimation\s+of\s+loss|"
    r"transcript\s+of\s+earnings|audio\s+recording|investor\s+presentation|analyst.{0,15}meet|"
    r"intimation\s+of\s+schedule\s+of\s+(?:analyst|investor)|postal\s+ballot|scrutinizer|voting\s+results|"
    r"reaffirmation|reaffirmed|"
    r"tripartite\s+agreement|listing\s+agreement|escrow\s+agreement|depository\s+agreement|"
    r"incorporation\s+of\s+(?:a\s+)?(?:company|subsidiary|wholly\s+owned\s+subsidiary|step[\s-]+down\s+subsidiary|spv)|"
    r"section\s+8\s+of\s+the\s+companies\s+act|limited\s+by\s+guarantee|"
    r"updates?\s+on\s+acquisition|completion\s+of\s+acquisition|closure\s+of\s+acquisition|"
    r"corrigendum|"
    r"disclosures?\s+under\s+reg(?:ulation)?\.?\s*(?:10|29|31)|"
    r"intimation\s+under\s+reg(?:ulation)?\.?\s*(?:10|29|31)"
    r")\b|\breg(?:ulation)?\.?\s*(?:10|29|31)\s*\(\s*[1-6]\s*\))", re.I
)

# Prevents the SEBI SAST law title from triggering "takeover" in M_AND_A
STATUTE_TITLE_PATTERN = re.compile(
    r"\bsubstantial\s+acquisition\s+of\s+shares(?:\s*(?:&|and)\s*takeovers?)?\b", re.I
)

CATEGORY_BADGE = {
    "BUYBACK": "💰 BUYBACK",
    "BONUS_SPLIT": "🎁 BONUS / SPLIT",
    "DIVIDEND": "💵 SPECIAL DIVIDEND",
    "DELISTING": "🚪 DELISTING",
    "ORDER": "🏗️ ORDER / DEAL WIN",
    "APPROVAL": "🧬 REGULATORY / USFDA",
    "FUNDRAISE": "📈 FUNDRAISE / QIP / PREF",
    "M_AND_A": "🤝 M&A / DEMERGER",
    "CAPEX": "🏭 CAPEX / EXPANSION",
    "TURNAROUND": "🚀 TURNAROUND / UPGRADE",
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
stats = {"bse_polls": 0, "nse_polls": 0, "alerts_sent": 0}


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


def match_filing(company: str, symbol: str, text: str) -> tuple[str | None, bool, str]:
    """Returns (category, is_board_meet_intimation, meeting_date_str)."""
    clean_text = re.sub(r"\s+", " ", re.sub(r"[_/]+", " ", text))
    if NOISE_PATTERN.search(clean_text):
        return None, False, ""

    clean_text = STATUTE_TITLE_PATTERN.sub(" ", clean_text)

    matched_cat = None
    for category, pattern in CATALYST_PATTERNS.items():
        if pattern.search(clean_text):
            matched_cat = category
            break

    if not matched_cat:
        upper_ident = f"{symbol} {company}".upper()
        if any(vip in upper_ident for vip in VIP_WATCHLIST):
            matched_cat = "VIP"

    if not matched_cat:
        return None, False, ""

    is_bm_intimation = (
        matched_cat in BOARD_MEET_CATALYSTS
        and bool(BOARD_MEET_INTIMATION_PATTERN.search(clean_text))
        and not bool(BOARD_MEET_OUTCOME_PATTERN.search(clean_text))
    )

    meeting_date = ""
    if is_bm_intimation:
        date_match = MEETING_DATE_PATTERN.search(text)
        if date_match:
            meeting_date = date_match.group(1).strip()

    return matched_cat, is_bm_intimation, meeting_date


def claim_if_new(raw_id: str, company: str, dedup_cat: str) -> bool:
    now_ts = time.time()
    dedup_key = f"{normalize_company(company)}|{dedup_cat}"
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
    with state_lock:
        if raw_id in seen_ids:
            return "seen"

    if filing_dt is not None:
        age_sec = (now_ist() - filing_dt).total_seconds()
        if age_sec > MAX_AGE_SECONDS:
            with state_lock:
                seen_ids[raw_id] = time.time()
            return "stale"

    category, is_bm, meeting_date = match_filing(company, symbol, subject)
    if not category:
        with state_lock:
            seen_ids[raw_id] = time.time()
        return "ignored"

    dedup_cat = f"BM_{category}" if is_bm else category
    if not claim_if_new(raw_id, company, dedup_cat):
        return "seen"

    alert_queue.put(
        {
            "exchange": exchange,
            "category": category,
            "is_bm": is_bm,
            "meeting_date": meeting_date,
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
    """Processes BSE rows. Returns True if stale filings reached."""
    hit_stale = False
    for row in rows:
        news_id = str(row.get("NEWSID", "")).strip()
        if not news_id:
            continue
        company = (row.get("SLONGNAME") or "Unknown").strip()
        scrip = str(row.get("SCRIP_CD") or "").strip()
        subcat = (row.get("SUBCATNAME") or "").strip()
        newssub = (row.get("NEWSSUB") or "").strip()
        headline = (row.get("HEADLINE") or "").strip()
        more = (row.get("MORE") or "").strip()
        parts = [p for p in (subcat, newssub, headline, more) if p]
        subject = " — ".join(dict.fromkeys(parts))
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
            resp = session.get(BSE_URL, params=bse_params(1), headers=BSE_HEADERS, timeout=5.0)
            if resp.status_code == 200:
                backoff = BSE_POLL_SECONDS
                rows = resp.json().get("Table") or []
                handle_bse_rows(rows[:30])
                with state_lock:
                    stats["bse_polls"] += 1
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
                with state_lock:
                    stats["nse_polls"] += 1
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


# ================= TELEGRAM DISPATCHER =================
def clean_headline(subject: str, company: str, symbol: str) -> str:
    text = re.sub(r"\s+", " ", subject or "").strip()
    # Remove redundant leading "Company Name - ScripCode -"
    if symbol:
        text = re.sub(
            rf"^{re.escape(company)}\s*[-–—]\s*{re.escape(symbol)}\s*[-–—:]\s*",
            "",
            text,
            flags=re.I,
        )
    # Remove "Announcement/Disclosure/Intimation under Regulation 30 (LODR)..." boilerplate
    text = re.sub(
        r"\b(?:announcement|disclosure|intimation|update)s?\s+under\s+reg(?:ulation)?\.?\s*30"
        r"(?:\s*(?:of\s+)?(?:sebi\s*)?\(?(?:lodr|listing\s+obligations\s+and\s+disclosure\s+requirements)\)?(?:\s*regulations?,?\s*2015)?)?\s*[-–—:,]*\s*",
        "",
        text,
        flags=re.I,
    )
    text = re.sub(r"^[\s\-–—:]+", "", text).strip()
    if len(text) > 220:
        text = text[:217].rstrip() + "..."
    return text


def telegram_worker() -> None:
    session = cf_requests.Session()
    tg_url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"

    def post_tg(text: str, silent: bool = False) -> int | None:
        if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
            print(f"[DRY RUN] {text}")
            return -1
        r = session.post(
            tg_url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
                "disable_notification": silent,
            },
            timeout=5.0,
        )
        if r.status_code != 200:
            print(f"[TG] Failed ({r.status_code}): {r.text}")
            return None
        return (r.json().get("result") or {}).get("message_id")

    while not stop_event.is_set() or not alert_queue.empty():
        try:
            item = alert_queue.get(timeout=1.0)
        except queue.Empty:
            continue

        try:
            if "system_msg" in item:
                post_tg(item["system_msg"], silent=True)
                continue

            base_badge = CATEGORY_BADGE.get(item["category"], item["category"])
            badge = f"📅 BOARD MEET • {base_badge}" if item["is_bm"] else base_badge
            comp = html.escape(item["company"])
            sym = html.escape(item["symbol"])
            exch = item["exchange"]
            mode_tag = " [SWEEP]" if MODE == "sweep" else ""

            header_block = (
                f"<b>{badge}</b>  [{exch}]{mode_tag}\n"
                f"🏢 <b>{comp}</b> (<code>{sym}</code>)"
            )

            bm_date_line = ""
            if item["is_bm"]:
                m_date = html.escape(item["meeting_date"]) if item["meeting_date"] else "Check PDF"
                bm_date_line = f"\n📆 <b>Board Meet Date:</b> {m_date}"

            # Instant, zero-latency filing headline (stripped of Reg 30 boilerplate)
            clean_subj = clean_headline(item.get("subject") or "", item["company"], item["symbol"])
            headline_block = f"\n📝 <i>{html.escape(clean_subj)}</i>" if clean_subj else ""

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

            msg = f"{header_block}{bm_date_line}{headline_block}{time_line}{pdf_line}"
            msg_id = post_tg(msg, silent=False)

            if msg_id is not None:
                with state_lock:
                    stats["alerts_sent"] += 1
                print(f"[ALERT SENT] [{exch}] {'BM_' if item['is_bm'] else ''}{item['category']} | {item['company']}")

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
            start_str = now_ist().strftime("%H:%M:%S IST")
            end_time = time.monotonic() + (RUN_MINUTES * 60)
            last_heartbeat = time.monotonic()
            print(
                f"[SYS] LIVE Fast Screener started at {start_str} "
                f"| Duration: {RUN_MINUTES}m | BSE: {BSE_POLL_SECONDS}s | NSE: {NSE_POLL_SECONDS}s"
            )
            if SEND_STARTUP_PING:
                alert_queue.put(
                    {
                        "system_msg": (
                            f"🟢 <b>Exchange Screener Live</b> ({start_str})\n"
                            f"⚡ BSE: {BSE_POLL_SECONDS}s • NSE: {NSE_POLL_SECONDS}s"
                        )
                    }
                )

            bse_t = threading.Thread(target=bse_live_worker, name="bse-live", daemon=True)
            nse_t = threading.Thread(target=nse_live_worker, name="nse-live", daemon=True)
            bse_t.start()
            nse_t.start()

            while not stop_event.is_set() and time.monotonic() < end_time:
                stop_event.wait(2.0)
                if time.monotonic() - last_heartbeat >= HEARTBEAT_SECONDS:
                    with state_lock:
                        b_cnt = stats["bse_polls"]
                        n_cnt = stats["nse_polls"]
                        a_cnt = stats["alerts_sent"]
                    print(
                        f"[HEARTBEAT] {now_ist().strftime('%H:%M:%S IST')} "
                        f"| BSE: {b_cnt} | NSE: {n_cnt} | Alerts: {a_cnt}"
                    )
                    last_heartbeat = time.monotonic()
    finally:
        stop_event.set()
        alert_queue.join()
        tg_thread.join(timeout=10.0)
        save_state()
        print(f"[SYS] Clean shutdown complete at {now_ist().strftime('%H:%M:%S IST')}.")


if __name__ == "__main__":
    main()
