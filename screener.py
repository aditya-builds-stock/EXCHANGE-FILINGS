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
REQUEST_TIMEOUT_SEC = 8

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
        "qip", "qualified institutional placement", "preferential issue",
        "rights issue", "fund raising", "fundraising", "ncd",
    ],
    "EARNINGS": [
        "financial results", "quarterly results", "audited results",
        "unaudited results", "outcome of board meeting",
    ],
}

# Routine corporate noise to drop immediately before hitting Gemini
NOISE_PHRASES = [
    "trading window",
    "closure of trading window",
    "investor meet",
    "analyst meet",
    "earnings call",
    "conference call",
    "newspaper publication",
    "newspaper advertisement",
    "loss of share certificate",
    "duplicate share certificate",
    "reconciliation of share capital",
    "compliance certificate",
    "statement of investor complaints",
    "corporate governance",
    "shareholding pattern",
    "change in registered office",
    "intimation of schedule of analyst",
    "credit rating",
    "agm",
    "egm",
    "postal ballot",
    "scrutinizer",
    "e-voting",
    "book closure",
    "record date",
    "esop",
    "allotment of shares under",
]

# Protected categories bypass Gemini for instant alerts
PROTECTED_CATEGORIES = {"BUYBACK", "BONUS_SPLIT", "DELISTING", "M_AND_A"}


# ================= STATE & HELPERS =================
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
    s = re.sub(r"\b(limited|ltd|pvt|private|india|industries|enterprises|corp|corporation)\b", "", s)
    s = re.sub(r"[^a-z0-9]", "", s)
    return s[:24]


def detect_category(text: str) -> str | None:
    t = text.lower()
    for cat, keywords in CATALYST_GROUPS.items():
        for kw in keywords:
            if kw in t:
                return cat
    return None


def is_routine_noise(text: str) -> bool:
    t = text.lower()
    return any(phrase in t for phrase in NOISE_PHRASES)


def parse_bse_time(dt_str: str) -> float:
    for fmt in ("%Y-%m-%dT%H:%M:%S.%f", "%Y-%m-%dT%H:%M:%S", "%d/%m/%Y %H:%M:%S"):
        try:
            dt = datetime.strptime(dt_str[:26], fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except Exception:
            continue
    return time.time()


def parse_nse_time(dt_str: str) -> float:
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M"):
        try:
            dt = datetime.strptime(dt_str.strip(), fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except Exception:
            continue
    return time.time()


# ================= EXCHANGE FETCHERS =================
def fetch_bse_filings() -> list[dict]:
    today = datetime.now(IST).strftime("%Y%m%d")
    url = (
        "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
        f"?pageno=1&strCat=-1&strPrevDate={today}&strScrip=&strSearch=P&strToDate={today}&strType=C&subcategory=-1"
    )
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Referer": "https://www.bseindia.com/",
        "Origin": "https://www.bseindia.com",
        "Accept": "application/json, text/plain, */*",
    }
    try:
        r = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        rows = r.json().get("Table", [])
        filings = []
        for row in rows:
            news_id = str(row.get("NEWSID", "")).strip()
            if not news_id:
                continue
            scrip = str(row.get("SCRIP_CD", "")).strip()
            company = str(row.get("SLONGNAME", "")).strip() or scrip
            headline = str(row.get("NEWSSUB", "") or row.get("HEADLINE", "")).strip()
            att = str(row.get("ATTACHMENTNAME", "")).strip()
            pdf_url = f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{att}" if att else ""
            dt_str = str(row.get("NEWS_DT", "") or row.get("DT_TM", "")).strip()
            ts = parse_bse_time(dt_str)
            filings.append({
                "unique_id": f"BSE:{news_id}",
                "exchange": "BSE",
                "code": scrip,
                "company": company,
                "headline": headline,
                "pdf_url": pdf_url,
                "timestamp": ts,
                "ist_time": datetime.fromtimestamp(ts, IST).strftime("%d-%b %H:%M"),
            })
        print(f"[BSE] Fetched {len(filings)} filings")
        return filings
    except Exception as e:
        print(f"[BSE] Fetch error: {e}")
        return []


def fetch_nse_filings() -> list[dict]:
    url = "https://www.nseindia.com/api/corporate-announcements?index=equities"
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
    }
    try:
        session = cffi_requests.Session(impersonate="chrome124")
        session.get("https://www.nseindia.com/", headers=headers, timeout=REQUEST_TIMEOUT_SEC)
        r = session.get(url, headers=headers, timeout=REQUEST_TIMEOUT_SEC)
        r.raise_for_status()
        rows = r.json()
        if not isinstance(rows, list):
            print("[NSE] Unexpected response format")
            return []
        filings = []
        for row in rows[:80]:
            seq_id = str(row.get("seq_id") or row.get("attchmntFile") or "").strip()
            if not seq_id:
                continue
            symbol = str(row.get("symbol", "")).strip().upper()
            company = str(row.get("sm_name", "")).strip() or symbol
            desc = str(row.get("desc", "")).strip()
            att_text = str(row.get("attchmntText", "")).strip()
            headline = f"{desc} - {att_text}".strip(" -")
            pdf_url = str(row.get("attchmntFile", "")).strip()
            dt_str = str(row.get("an_dt") or row.get("sort_date") or "").strip()
            ts = parse_nse_time(dt_str)
            filings.append({
                "unique_id": f"NSE:{seq_id}",
                "exchange": "NSE",
                "code": symbol,
                "company": company,
                "headline": headline,
                "pdf_url": pdf_url,
                "timestamp": ts,
                "ist_time": datetime.fromtimestamp(ts, IST).strftime("%d-%b %H:%M"),
            })
        print(f"[NSE] Fetched {len(filings)} filings")
        return filings
    except Exception as e:
        print(f"[NSE] Fetch error: {e}")
        return []


# ================= GEMINI SCORER =================
def evaluate_with_gemini(item: dict) -> dict | None:
    prompt = f"""You are an Indian equity market analyst screening corporate filings for high-impact stock catalysts.
Evaluate this filing:
Company: {item['company']} ({item['exchange']}: {item['code']})
Headline: {item['headline']}

Return ONLY a valid JSON object with these exact keys:
- "impact_score": integer 1 to 10 (10 = massive positive/negative catalyst like major order win vs market cap, buyback, bonus, USFDA approval, major M&A; 1-4 = routine/immaterial)
- "action": one of "BULLISH", "BEARISH", "WATCH", "IGNORE"
- "summary": concise 1-2 sentence summary (max 200 chars) of why it matters or doesn't.
"""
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
            r = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT_SEC)
            if r.status_code == 429:
                print(f"[Gemini] 429 rate limit on {model}, trying fallback...")
                continue
            if r.status_code != 200:
                print(f"[Gemini] {model} HTTP {r.status_code}: {r.text[:120]}")
                continue
            data = r.json()
            raw_text = data["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(raw_text)
            return {
                "impact_score": int(parsed.get("impact_score", 0)),
                "action": str(parsed.get("action", "WATCH")).upper(),
                "summary": str(parsed.get("summary", item["headline"][:180])),
            }
        except Exception as e:
            print(f"[Gemini] {model} error: {e}")
            continue
    return None


# ================= TELEGRAM ALERT =================
def send_telegram_alert(
    item: dict,
    eval_result: dict,
    category: str,
    is_vip: bool = False,
    is_protected: bool = False,
) -> bool:
    company = html.escape(item["company"])
    exchange = html.escape(item["exchange"])
    code = html.escape(item["code"])
    ist_time = html.escape(item["ist_time"])
    headline = html.escape(item["headline"][:260])
    summary = html.escape(eval_result.get("summary", "")[:240])
    action = html.escape(str(eval_result.get("action", "WATCH")).upper())
    score = int(eval_result.get("impact_score", 0))
    cat_label = html.escape(category or "CATALYST")

    if is_vip:
        badge = f"🚨 <b>VIP WATCHLIST • {cat_label}</b>"
    elif is_protected:
        badge = f"⚡ <b>INSTANT ALERT • {cat_label}</b>"
    else:
        badge = f"🔥 <b>CATALYST • {cat_label}</b>"

    lines = [
        badge,
        f"🏢 <b>{company}</b>  <code>{exchange}:{code}</code>",
        f"🎯 <b>Action:</b> <code>{action}</code>  |  <b>Score:</b> <b>{score}/10</b>",
        f"🕒 <b>Time:</b> {ist_time} IST",
        f"📝 <b>Summary:</b> {summary}",
    ]
    if headline and headline.lower() != summary.lower():
        lines.append(f"📰 <i>{headline}</i>")
    if item.get("pdf_url"):
        pdf_url = html.escape(item["pdf_url"], quote=True)
        lines.append(f'📄 <a href="{pdf_url}">View Official Filing (PDF)</a>')

    msg = "\n".join(lines)
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": msg,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }

    for attempt in range(2):
        try:
            r = requests.post(url, json=payload, timeout=REQUEST_TIMEOUT_SEC)
            if r.status_code == 200:
                return True
            print(f"[Telegram] HTTP {r.status_code}: {r.text[:140]}")
            if r.status_code in (429, 500, 502, 503, 504) and attempt == 0:
                time.sleep(1.0)
                continue
            return False
        except requests.RequestException as e:
            print(f"[Telegram] Request error (attempt {attempt + 1}): {e}")
            if attempt == 0:
                time.sleep(1.0)
                continue
            return False
    return False


# ================= MAIN =================
def main() -> None:
    if os.environ.get("TELEGRAM_TEST_PING", "").strip().lower() in ("1", "true", "yes"):
        try:
            ping = requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": "✅ Dual-Exchange Screener (BSE + NSE) is live and connected!",
                },
                timeout=REQUEST_TIMEOUT_SEC,
            )
            print(f"[Telegram Test Ping] HTTP {ping.status_code}: {ping.text[:140]}")
        except Exception as e:
            print(f"[Telegram Test Ping] Error: {e}")

    now_ts = time.time()
    min_valid_ts = now_ts - (MAX_FILING_AGE_HOURS * 3600)

    state = load_state(now_ts)
    seen_ids = state["seen_ids"]
    seen_fingerprints = state["seen_fingerprints"]

    with ThreadPoolExecutor(max_workers=2) as executor:
        bse_future = executor.submit(fetch_bse_filings)
        nse_future = executor.submit(fetch_nse_filings)
        bse_filings = bse_future.result()
        nse_filings = nse_future.result()

    # Sort newest-first so breaking news is never stuck behind older filings
    all_filings = sorted(bse_filings + nse_filings, key=lambda x: x["timestamp"], reverse=True)

    sent_count = 0
    instant_count = 0
    gemini_calls = 0
    dedup_skipped = 0
    ai_queue = []

    for item in all_filings:
        uid = item["unique_id"]
        if uid in seen_ids:
            continue
        if item["timestamp"] < min_valid_ts:
            continue

        is_vip = item["code"] in VIP_WATCHLIST
        if not is_vip and is_routine_noise(item["headline"]):
            seen_ids[uid] = now_ts
            continue

        category = detect_category(item["headline"])
        if not is_vip and not category:
            seen_ids[uid] = now_ts
            continue

        fp = f"{normalize_company(item['company'])}|{category or 'VIP'}"
        if fp in seen_fingerprints:
            dedup_skipped += 1
            seen_ids[uid] = now_ts
            continue

        is_protected = category in PROTECTED_CATEGORIES
        if is_vip or is_protected:
            eval_result = {
                "impact_score": 10 if is_vip else 9,
                "action": "VIP" if is_vip else "CATALYST",
                "summary": item["headline"][:220],
            }
            if send_telegram_alert(
                item,
                eval_result,
                category or "VIP",
                is_vip=is_vip,
                is_protected=is_protected,
            ):
                sent_count += 1
                instant_count += 1
                seen_ids[uid] = now_ts
                seen_fingerprints[fp] = now_ts
        else:
            ai_queue.append((item, category, fp))

    for idx, (item, category, fp) in enumerate(ai_queue):
        if gemini_calls >= MAX_GEMINI_CALLS_PER_RUN:
            print(f"[Main] Reached MAX_GEMINI_CALLS_PER_RUN ({MAX_GEMINI_CALLS_PER_RUN}); stopping AI eval.")
            break

        uid = item["unique_id"]
        if fp in seen_fingerprints:
            dedup_skipped += 1
            seen_ids[uid] = now_ts
            continue

        eval_result = evaluate_with_gemini(item)
        gemini_calls += 1

        if eval_result:
            score = eval_result["impact_score"]
            action = eval_result["action"]
            if score >= MIN_IMPACT_SCORE and action != "IGNORE":
                if send_telegram_alert(item, eval_result, category):
                    sent_count += 1
                    seen_fingerprints[fp] = now_ts
            seen_ids[uid] = now_ts

        if idx + 1 < len(ai_queue) and gemini_calls < MAX_GEMINI_CALLS_PER_RUN:
            time.sleep(GEMINI_CALL_DELAY_SEC)

    save_state(state)
    print(
        f"[Done] Sent={sent_count} (Instant={instant_count}), "
        f"GeminiCalls={gemini_calls}, DedupSkipped={dedup_skipped}"
    )


if __name__ == "__main__":
    main()
