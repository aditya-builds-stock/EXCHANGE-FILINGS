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
GEMINI_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
    "gemini-3.6-flash",
]

# VIP Watchlist: Add BSE 6-digit Scrip Codes OR NSE Symbols (uppercase)
# Filings from these bypass keyword & AI score filters
VIP_WATCHLIST = {
    # "533278", "COALINDIA",
    # "500875", "ITC",
}

# High-impact catalysts grouped by canonical bucket (used for cross-exchange dedup)
CATALYST_GROUPS = {
    "BUYBACK": ["buyback", "buy-back"],
    "BONUS_SPLIT": ["bonus issue", "bonus share", "stock split", "sub-division", "sub division"],
    "DIVIDEND": ["special dividend"],
    "DELISTING": ["delisting"],
    "ORDER": [
        "award of order", "receipt of order", "bagged order", "major order",
        "work order", "letter of award", "letter of intent", "letter of acceptance",
        "purchase order", "contract awarded", "l1 bidder", "new order", "order win",
    ],
    "M_AND_A": [
        "demerger", "amalgamation", "merger", "acquisition",
        "open offer", "strategic stake", "slump sale", "joint venture",
    ],
    "CAPEX": ["commercial production", "commissioning", "capacity expansion", "greenfield", "brownfield"],
    "FUNDRAISE": ["preferential issue", "qualified institutional placement", "qip", "rights issue"],
}

# Routine compliance noise dropped before calling Gemini (never drops protected categories)
NOISE_PHRASES = [
    "loss of share certificate", "duplicate share certificate", "trading window",
    "newspaper publication", "analyst / institutional investor", "investor meet",
    "schedule of analyst", "postal ballot", "scrutinizer", "esop", "esos",
    "compliance certificate", "reconciliation of share capital",
    "grievance redressal", "statement of deviation", "intimation of record date",
]
PROTECTED_CATEGORIES = {"BUYBACK", "BONUS_SPLIT", "DELISTING", "M_AND_A"}


# ================= STATE PERSISTENCE =================
def load_state(now_ts: float) -> dict:
    if not os.path.exists(STATE_FILE):
        return {"seen_ids": {}, "seen_fingerprints": {}}
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {"seen_ids": {}, "seen_fingerprints": {}}

    cutoff = now_ts - (DEDUP_WINDOW_HOURS * 3600)
    return {
        "seen_ids": {k: v for k, v in data.get("seen_ids", {}).items() if v >= cutoff},
        "seen_fingerprints": {k: v for k, v in data.get("seen_fingerprints", {}).items() if v >= cutoff},
    }


def save_state(state: dict) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)


# ================= HELPERS =================
def normalize_company(name: str) -> str:
    text = (name or "").lower()
    text = re.sub(r"[^a-z0-9\s]", " ", text)
    text = re.sub(
        r"\b(limited|ltd|private|pvt|corporation|corp|company|co|public|inc|plc)\b",
        " ",
        text,
    )
    return re.sub(r"\s+", "", text).strip()


def detect_category(headline: str):
    lower = (headline or "").lower()
    for category, keywords in CATALYST_GROUPS.items():
        if any(kw in lower for kw in keywords):
            return category
    return None


def is_routine_noise(headline: str, category: str) -> bool:
    if category in PROTECTED_CATEGORIES:
        return False
    lower = (headline or "").lower()
    return any(phrase in lower for phrase in NOISE_PHRASES)


def parse_bse_time(date_str: str) -> float:
    try:
        clean = (date_str or "").split(".")[0]
        dt = datetime.fromisoformat(clean).replace(tzinfo=IST)
        return dt.timestamp()
    except Exception:
        return time.time()


def parse_nse_time(date_str: str) -> float:
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%b-%Y %H:%M"):
        try:
            dt = datetime.strptime((date_str or "").strip(), fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except Exception:
            continue
    return time.time()


# ================= BSE FETCHER =================
def fetch_bse_filings() -> list:
    filings = []
    today_ist = datetime.now(IST).strftime("%Y%m%d")
    headers = {
        "Referer": "https://www.bseindia.com/",
        "Origin": "https://www.bseindia.com",
        "Accept": "application/json, text/plain, */*",
    }

    try:
        with cffi_requests.Session(impersonate="chrome") as session:
            for page in (1, 2):
                url = (
                    "https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                    f"?pageno={page}&strCat=-1&strPrevDate={today_ist}"
                    f"&strScrip=&strSearch=P&strToDate={today_ist}&strType=C&subcategory=-1"
                )
                res = session.get(url, headers=headers, timeout=12)
                if res.status_code != 200:
                    print(f"[BSE] Page {page} HTTP {res.status_code}")
                    break

                rows = res.json().get("Table") or []
                if not rows:
                    break

                for row in rows:
                    attach = row.get("ATTACHMENTNAME") or ""
                    pdf_url = (
                        f"https://www.bseindia.com/xml-data/corpfiling/AttachLive/{attach}"
                        if attach
                        else "https://www.bseindia.com/corporates/ann.html"
                    )
                    headline = f"{row.get('NEWSSUB', '')} {row.get('HEADLINE', '')}".strip()
                    filings.append(
                        {
                            "exchange": "BSE",
                            "unique_id": f"BSE_{row.get('NEWSID')}",
                            "company": (row.get("SLONGNAME") or "").replace("-$", "").strip(),
                            "symbol": "",
                            "scrip_code": str(row.get("SCRIP_CD") or "").strip(),
                            "headline": headline,
                            "timestamp": parse_bse_time(row.get("NEWS_DT", "")),
                            "display_time": (row.get("NEWS_DT") or "").replace("T", " ").split(".")[0],
                            "pdf_url": pdf_url,
                        }
                    )

                if len(rows) < 50:
                    break
    except Exception as e:
        print(f"[BSE] Fetch error: {e}")

    return filings


# ================= NSE FETCHER (TLS-IMPERSONATED) =================
def fetch_nse_filings() -> list:
    filings = []
    base_headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
    }

    for attempt in range(2):
        try:
            with cffi_requests.Session(impersonate="chrome") as session:
                session.get("https://www.nseindia.com/", timeout=12)
                time.sleep(1.0)
                session.get(
                    "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
                    timeout=12,
                )
                time.sleep(0.5)

                res = session.get(
                    "https://www.nseindia.com/api/corporate-announcements?index=equities",
                    headers=base_headers,
                    timeout=12,
                )
                if res.status_code != 200:
                    print(f"[NSE] Attempt {attempt + 1} HTTP {res.status_code}")
                    time.sleep(2)
                    continue

                data = res.json()
                if not isinstance(data, list):
                    return []

                for row in data[:60]:
                    symbol = (row.get("symbol") or "").upper().strip()
                    seq_id = row.get("seq_id") or f"{symbol}_{row.get('an_dt', '')}"
                    headline = f"{row.get('desc', '')} - {row.get('attchmntText', '')}".strip(" -")
                    filings.append(
                        {
                            "exchange": "NSE",
                            "unique_id": f"NSE_{seq_id}",
                            "company": (row.get("sm_name") or symbol).strip(),
                            "symbol": symbol,
                            "scrip_code": "",
                            "headline": headline,
                            "timestamp": parse_nse_time(row.get("an_dt", "")),
                            "display_time": (row.get("an_dt") or "").strip(),
                            "pdf_url": row.get("attchmntFile")
                            or "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
                        }
                    )
                return filings
        except Exception as e:
            print(f"[NSE] Attempt {attempt + 1} error: {e}")
            time.sleep(2)

    return filings


# ================= GEMINI SCORER =================
def evaluate_with_gemini(item: dict):
    prompt = (
        "You are a sharp Indian equity market analyst filtering corporate filings for a swing trader. "
        "Rate the real short-term price-moving impact from 1 to 10.\n"
        "Scoring rubric:\n"
        "- 8-10: Major concrete catalyst (large order win with clear value, tender buyback, demerger, bonus/split, major capex commissioning, M&A).\n"
        "- 6-7: Meaningful development
