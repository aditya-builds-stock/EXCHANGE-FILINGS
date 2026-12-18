from concurrent.futures import ThreadPoolExecutor
import html
import json
import os
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from curl_cffi import requests as cffi_requests

# ================= CONFIGURATION =================
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip()
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

IST = ZoneInfo("Asia/Kolkata")
STATE_FILE = "state.json"

# Minimum Gemini Impact Score (1-10) required to trigger a Telegram alert
MIN_IMPACT_SCORE = 6

# Keep deduplication memory for 48 hours; ignore stale filings older than 12 hours
DEDUP_WINDOW_HOURS = 48
MAX_FILING_AGE_HOURS = 12

# Protects Gemini free-tier RPM limits on peak filing days
MAX_GEMINI_CALLS_PER_RUN = 12
GEMINI_CALL_DELAY_SEC = 1.2
REQUEST_TIMEOUT_SEC = 12

GEMINI_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
    "gemini-3.6-flash",
]

# VIP Watchlist: Add BSE 6-digit Scrip Codes OR NSE Symbols (uppercase)
# Filings from these bypass keyword, AI score, and Gemini filters for instant alerts
VIP_WATCHLIST = {
    # "533278", "COALINDIA",
    # "500875", "ITC",
}

# High-impact catalysts grouped by canonical bucket (used for cross-exchange dedup)
PROTECTED_CATEGORIES = {"BUYBACK", "BONUS_SPLIT", "DELISTING", "M_AND_A"}

CATALYST_GROUPS = {
    "BUYBACK": [
        "buyback",
        "buy-back",
        "buy back",
        "buyback intimation",
        "buy-back intimation",
        "proposal for buyback",
        "proposal of buyback",
        "board meeting for buyback",
        "board meeting - buyback",
        "board meeting to consider buyback",
        "board meeting for buy-back",
        "board meeting for buy back",
        "consider buyback",
        "buyback of equity shares",
        "buy-back of equity shares",
    ],
    "BONUS_SPLIT": ["bonus issue", "bonus share", "stock split", "sub-division", "subdivision"],
    "DIVIDEND": ["special dividend"],
    "DELISTING": ["delisting"],
    "ORDER": [
        "order win", "new order", "bagged", "awarded", "letter of award", "loa",
        "work order", "contract", "purchase order", "supply order",
    ],
    "EXPANSION": [
        "commissioning", "commencement of commercial", "commercial production",
        "new plant", "capacity expansion", "capex", "greenfield", "brownfield",
        "joint venture", "mou", "memorandum of understanding", "strategic partnership",
    ],
    "REGULATORY": ["usfda", "fda", "dcgi", "approval", "patent", "nod", "clearance"],
    "M_AND_A": [
        "acquisition", "acquire", "merger", "amalgamation", "demerger",
        "stake sale", "divestment", "slump sale", "open offer", "takeover",
    ],
    "FUNDRAISE": [
        "qip", "preferential issue", "preferential allotment", "rights issue", "ncd",
    ],
    "EARNINGS": [
        "financial results", "quarterly results", "audited results",
        "unaudited results", "outcome of board meeting",
    ],
}

# Routine corporate noise dropped immediately unless from VIP_WATCHLIST or in PROTECTED_CATEGORIES
NOISE_PHRASES = [
    "trading window",
    "closure of trading window",
    "newspaper advertisement",
    "newspaper publication",
    "loss of share certificate",
    "duplicate share certificate",
    "investor meet",
    "analyst meet",
    "earnings call",
    "conference call",
    "transcript",
    "audio recording",
    "investor presentation",
    "postal ballot",
    "e-voting",
    "evoting",
    "scrutinizer",
    "agm",
    "egm",
    "annual general meeting",
    "reconciliation of share capital",
    "certificate under regulation 74(5)",
    "regulation 74(5)",
    "regulation 30(5)",
    "statement of deviation",
    "book closure",
    "record date",
    "demat",
    "kyc",
    "credit rating",
    "esop",
    "allotment of shares under esop",
    "change in rta",
    "registrar and share transfer agent",
    "compliance certificate",
    "corporate governance report",
    "shareholding pattern",
    "grievance redressal",
]


def load_state(now_ts: float) -> dict:
    cutoff = now_ts - (DEDUP_WINDOW_HOURS * 3600)
    default_state = {"seen_ids": {}, "seen_fingerprints": {}}
    if not os.path.exists(STATE_FILE):
        return default_state
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        seen_ids = {k: v for k, v in data.get("seen_ids", {}).items() if v >= cutoff}
        seen_fps = {k: v for k, v in data.get("seen_fingerprints", {}).items() if v >= cutoff}
        return {"seen_ids": seen_ids, "seen_fingerprints": seen_fps}
    except Exception as e:
        print(f"[State] Warning: could not load {STATE_FILE}: {e}")
        return default_state


def save_state(state: dict) -> None:
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
    except Exception as e:
        print(f"[State] Error saving {STATE_FILE}: {e}")


def normalize_company(name: str) -> str:
    s = name.lower()
    s = re.sub(r"\b(limited|ltd|pvt|private)\b", "", s)
    s = re.sub(r"[^a-z0-9]", "", s)
    return s


def detect_category(text: str) -> str | None:
    t = text.lower()
    for cat, keywords in CATALYST_GROUPS.items():
        for kw in keywords:
            if kw in t:
                return cat
    return None


def is_routine_noise(text: str, category: str | None = None) -> bool:
    if category in PROTECTED_CATEGORIES:
        return False
    t = text.lower()
    return any(p in t for p in NOISE_PHRASES)


def parse_bse_time(dt_str: str) -> float:
    if not dt_str:
        return time.time()
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%d-%m-%Y %H:%M:%S"):
        try:
            dt = datetime.strptime(dt_str[:26], fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except ValueError:
            continue
    return time.time()


def parse_nse_time(dt_str: str) -> float:
    if not dt_str:
        return time.time()
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(dt_str.strip(), fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except ValueError:
            continue
    return time.time()


def fetch_bse_filings() -> list[dict]:
    today = datetime.now(IST).strftime("%Y%m%d")
    warmup_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Dest": "document",
    }
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Referer": "https://www.bseindia.com/corporates/ann.html",
        "Origin": "https://www.bseindia.com",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Sec-Fetch-Site": "same-site",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Dest": "empty",
    }
    filings = []
    for imp in ("chrome", "chrome124", "safari15_5"):
        attempt_filings = []
        got_403 = False
        try:
            with cffi_requests.Session(impersonate=imp) as session:
                try:
                    session.get("https://www.bseindia.com/", headers=warmup_headers, timeout=REQUEST_TIMEOUT_SEC)
                    session.get("https://www.bseindia.com/corporates/ann.html", headers=warmup_headers, timeout=REQUEST_TIMEOUT_SEC)
                    time.sleep(0.3)
                except Exception as we:
                    print(f"[BSE] Warmup ({imp}) warning: {we}")
                for page in (1, 2):
                    url = (
                        f"https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                        f"?pageno={page}&strCat=-1&strPrevDate={today}&strScrip=&strSearch=P"
                        f"&strToDate={today}&strType=C&subcategory=-1"
                    )
                    r = session.get(url, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
                    if r.status_code != 200:
                        snippet = (r.text or "")[:200].replace("\n", " ")
                        print(f"[BSE] HTTP {r.status_code} ({imp}) on page {page}: {snippet}")
                        if r.status_code == 403:
                            got_403 = True
                        break
                    rows = r.json().get("Table", [])
                    if not rows:
                        break
                    for row in rows:
                        news_id = str(row.get("NEWSID", "")).strip()
                        if not news_id:
                            continue
                        company = (row.get("SLONGNAME") or "").strip()
                        code = str(row.get("SCRIP_CD") or "").strip()
                        headline = (row.get("NEWSSUB") or row.get("HEADLINE") or "").strip()
                        more = (row.get("MORE") or "").strip()
                        att = (row.get("ATTACHMENTNAME") or "").strip()
                        pdf_url = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}" if att else ""
                        ts = parse_bse_time(row.get("NEWS_DT") or row.get("DT_TM") or "")
                        attempt_filings.append({
                            "exchange": "BSE",
                            "unique_id": f"BSE_{news_id}",
                            "company": company,
                            "code": code,
                            "headline": f"{headline} {more}".strip(),
                            "display_headline": headline,
                            "pdf_url": pdf_url,
                            "timestamp": ts,
                            "time_str": datetime.fromtimestamp(ts, IST).strftime("%d %b, %I:%M %p IST"),
                        })
                    if page == 1:
                        time.sleep(0.3)
            if attempt_filings:
                filings = attempt_filings
                break
            if not got_403:
                break
        except Exception as e:
            print(f"[BSE] Error ({imp}): {e}")
    print(f"[BSE] Fetched {len(filings)} filings")
    return filings


def fetch_nse_filings() -> list[dict]:
    url = "https://www.nseindia.com/api/corporate-announcements?index=equities"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
    }
    for attempt in range(2):
        try:
            with cffi_requests.Session(impersonate="chrome") as session:
                session.get("https://www.nseindia.com/", headers=headers, timeout=REQUEST_TIMEOUT_SEC)
                time.sleep(1.0)
                session.get(
                    "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
                    headers=headers,
                    timeout=REQUEST_TIMEOUT_SEC,
                )
                time.sleep(0.5)
                r = session.get(url, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
                if r.status_code != 200:
                    print(f"[NSE] HTTP {r.status_code} (attempt {attempt + 1})")
                    if attempt == 0:
                        time.sleep(2)
                    continue
                rows = r.json()
                filings = []
                for row in rows:
                    seq_id = str(row.get("seq_id") or "").strip()
                    if not seq_id:
                        continue
                    company = (row.get("sm_name") or "").strip()
                    symbol = (row.get("symbol") or "").strip().upper()
                    desc = (row.get("desc") or "").strip()
                    att_text = (row.get("attchmntText") or "").strip()
                    att_file = (row.get("attchmntFile") or "").strip()
                    ts = parse_nse_time(row.get("an_dt") or "")
                    filings.append({
                        "exchange": "NSE",
                        "unique_id": f"NSE_{seq_id}",
                        "company": company,
                        "code": symbol,
                        "headline": f"{desc} {att_text}".strip(),
                        "display_headline": desc or att_text[:140],
                        "pdf_url": att_file,
                        "timestamp": ts,
                        "time_str": datetime.fromtimestamp(ts, IST).strftime("%d %b, %I:%M %p IST"),
                    })
                print(f"[NSE] Fetched {len(filings)} filings")
                return filings
        except Exception as e:
            print(f"[NSE] Error (attempt {attempt + 1}): {e}")
            if attempt == 0:
                time.sleep(2)
    return []


def evaluate_with_gemini(filing: dict, category: str | None) -> dict | None:
    prompt = f"""You are a sharp Indian equities analyst screening live BSE/NSE filings.
Evaluate this corporate announcement for immediate stock-price catalyst potential:

Company: {filing['company']} ({filing['code']})
Exchange: {filing['exchange']}
Matched Category: {category or 'VIP_WATCHLIST'}
Headline/Details: {filing['headline'][:900]}

Respond ONLY with valid JSON (no markdown fences):
{{
  "impact_score": <integer 1-10 where 8-10 = major catalyst like large order win vs market cap, M&A, USFDA approval, buyback, bonus/split; 6-7 = meaningful positive/negative update; 1-5 = minor/routine>,
  "action": "<BULLISH | BEARISH | WATCH>",
  "summary": "<1-2 crisp sentences with key numbers/rupee values/counterparty if mentioned>"
}}"""

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.1,
            "responseMimeType": "application/json",
        },
    }

    for model in GEMINI_MODELS:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={GEMINI_API_KEY}"
        try:
            r = requests.post(url, json=payload, timeout=max(REQUEST_TIMEOUT_SEC, 15))
            if r.status_code == 429:
                print(f"[GEMINI] 429 rate-limited on {model}, trying fallback...")
                time.sleep(0.5)
                continue
            if r.status_code != 200:
                print(f"[GEMINI] {model} HTTP {r.status_code}: {r.text[:160]}")
                continue
            data = r.json()
            raw_text = data["candidates"][0]["content"]["parts"][0]["text"].strip()
            raw_text = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_text).strip()
            parsed = json.loads(raw_text)
            return {
                "impact_score": int(parsed.get("impact_score", 0)),
                "action": str(parsed.get("action", "WATCH")).upper(),
                "summary": str(parsed.get("summary", filing["display_headline"])),
                "model": model,
            }
        except Exception as e:
            print(f"[GEMINI] Error on {model}: {e}")
            continue
    return None


def send_telegram_alert(filing: dict, category: str | None, ai_result: dict | None, is_vip: bool) -> bool:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    company = html.escape(filing["company"])
    code = html.escape(filing["code"])
    exchange = html.escape(filing["exchange"])
    headline = html.escape(filing["display_headline"][:220])
    time_str = html.escape(filing["time_str"])

    if ai_result:
        score = ai_result["impact_score"]
        action = html.escape(ai_result["action"])
        summary = html.escape(ai_result["summary"])
        badge = "🚨 <b>VIP</b> | " if is_vip else ""
        emoji = "🟢" if action == "BULLISH" else ("🔴" if action == "BEARISH" else "🟡")
        header = f"{badge}{emoji} <b>{company}</b> ({code}) | {exchange}"
        meta = f"<b>Score:</b> {score}/10 | <b>Bias:</b> {action} | <b>Tag:</b> {html.escape(category or 'VIP')}"
        body = f"<b>AI Take:</b> {summary}\n<b>Filing:</b> {headline}"
    else:
        badge = "🚨 <b>VIP WATCHLIST ALERT</b>" if is_vip else "⚡ <b>HIGH-SIGNAL FILING</b>"
        header = f"{badge}\n<b>{company}</b> ({code}) | {exchange}"
        meta = f"<b>Tag:</b> {html.escape(category or 'VIP')}"
        body = f"<b>Filing:</b> {headline}"

    link_line = f"\n📄 <a href=\"{html.escape(filing['pdf_url'])}\">Open Official PDF</a>" if filing["pdf_url"] else ""
    text = f"{header}\n{meta}\n🕒 {time_str}\n\n{body}{link_line}"

    try:
        r = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=REQUEST_TIMEOUT_SEC,
        )
        if r.status_code == 200:
            return True
        print(f"[TELEGRAM] HTTP {r.status_code}: {r.text[:160]}")
    except Exception as e:
        print(f"[TELEGRAM] Error: {e}")
    return False


def send_test_ping(bse_count: int, nse_count: int) -> None:
    if os.environ.get("SEND_TEST_PING", "").lower() != "true":
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    msg = (
        f"✅ <b>Exchange Filings Screener Test Ping</b>\n"
        f"BSE fetched: {bse_count} | NSE fetched: {nse_count}\n"
        f"Time: {datetime.now(IST).strftime('%d %b %Y, %I:%M %p IST')}"
    )
    try:
        requests.post(
            url,
            json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML"},
            timeout=REQUEST_TIMEOUT_SEC,
        )
    except Exception as e:
        print(f"[PING] Error: {e}")


def main() -> None:
    now_ts = time.time()
    print(f"=== Run started at {datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S IST')} ===")
    state = load_state(now_ts)
    seen_ids = state["seen_ids"]
    seen_fps = state["seen_fingerprints"]
    age_cutoff = now_ts - (MAX_FILING_AGE_HOURS * 3600)

    # Fetch BSE and NSE concurrently to cut run latency in half
    with ThreadPoolExecutor(max_workers=2) as pool:
        bse_future = pool.submit(fetch_bse_filings)
        nse_future = pool.submit(fetch_nse_filings)
        bse_filings = bse_future.result()
        nse_filings = nse_future.result()

    send_test_ping(len(bse_filings), len(nse_filings))

    all_filings = bse_filings + nse_filings
    # Sort newest-first so breaking news is never stuck behind older filings
    all_filings.sort(key=lambda x: x["timestamp"], reverse=True)

    gemini_calls = 0
    alerts_sent = 0

    for item in all_filings:
        uid = item["unique_id"]
        if uid in seen_ids:
            continue

        # Drop stale filings so a first run or state reset doesn't spam old news
        if item["timestamp"] < age_cutoff:
            seen_ids[uid] = now_ts
            continue

        is_vip = item["code"] in VIP_WATCHLIST
        category = detect_category(item["headline"])

        if not is_vip and is_routine_noise(item["headline"], category):
            seen_ids[uid] = now_ts
            continue

        if not is_vip and not category:
            seen_ids[uid] = now_ts
            continue

        comp_key = normalize_company(item["company"])
        fp = f"{comp_key}_{category or 'VIP'}" if comp_key else ""
        if fp and fp in seen_fps:
            seen_ids[uid] = now_ts
            continue

        ai_result = None
        if gemini_calls < MAX_GEMINI_CALLS_PER_RUN:
            if gemini_calls > 0:
                time.sleep(GEMINI_CALL_DELAY_SEC)
            ai_result = evaluate_with_gemini(item, category)
            gemini_calls += 1

        should_alert = False
        if is_vip:
            should_alert = True
        elif ai_result and ai_result["impact_score"] >= MIN_IMPACT_SCORE:
            should_alert = True
        elif ai_result is None and category in PROTECTED_CATEGORIES:
            # Fail-open only for critical corporate actions if Gemini is unavailable
            should_alert = True

        if should_alert:
            if send_telegram_alert(item, category, ai_result, is_vip):
                alerts_sent += 1

        seen_ids[uid] = now_ts
        if fp:
            seen_fps[fp] = now_ts

    save_state(state)
    print(f"=== Run complete | Gemini calls: {gemini_calls} | Alerts sent: {alerts_sent} ===")


if __name__ == "__main__":
    main()
