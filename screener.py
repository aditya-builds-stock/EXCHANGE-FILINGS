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
        "- 6-7: Meaningful development worth inspecting (moderate order win, strategic JV, significant fundraise).\n"
        "- 1-5: Routine compliance, board meeting notice without decision, vague/undisclosed-value minor order, procedural update, or fluff.\n"
        "Flag dilution/negative risk clearly in the summary if applicable.\n\n"
        f"Company: {item['company']}\n"
        f"Filing: {item['headline'][:600]}\n\n"
        'Respond ONLY in valid JSON: {"score": <int 1-10>, "summary": "<1 crisp sentence explaining impact & any risk>"}'
    )

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"responseMimeType": "application/json"},
    }
    headers = {
        "Content-Type": "application/json",
        "x-goog-api-key": GEMINI_API_KEY,
    }

    for model in GEMINI_MODELS:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        try:
            res = requests.post(url, headers=headers, json=payload, timeout=35)
            if res.status_code == 200:
                raw_text = res.json()["candidates"][0]["content"]["parts"][0]["text"].strip()
                raw_text = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_text)
                parsed = json.loads(raw_text)
                return {
                    "score": int(parsed.get("score", 0)),
                    "summary": str(parsed.get("summary", "")).strip(),
                }
            print(f"[Gemini] {model} HTTP {res.status_code}: {res.text[:140]}")
            if res.status_code in (429, 503):
                time.sleep(4)
        except Exception as e:
            print(f"[Gemini] {model} error: {e}")

    # Return None on temporary outage so main() retries on the next 5-min run
    return None


# ================= TELEGRAM SENDER =================
def send_telegram_alert(item: dict, ai: dict, is_vip: bool, category: str) -> bool:
    badge = "⭐ <b>PORTFOLIO VIP ALERT</b>" if is_vip else f"🚨 <b>{html.escape(category or 'CATALYST')} ALERT</b>"
    company = html.escape(item["company"])
    headline = html.escape(item["headline"][:320])
    summary = html.escape(ai["summary"])
    filed_at = html.escape(item["display_time"])
    pdf_url = html.escape(item["pdf_url"], quote=True)

    msg = (
        f"{badge} | 🏛️ <b>{item['exchange']} (First to File)</b>\n\n"
        f"<b>Company:</b> {company}\n"
        f"<b>Impact Score:</b> {ai['score']}/10\n"
        f"<b>Filed At:</b> {filed_at} IST\n\n"
        f"<b>Headline:</b> {headline}\n"
        f"<b>AI Take:</b> {summary}\n\n"
        f'📄 <a href="{pdf_url}">View Official Filing PDF</a>'
    )

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        res = requests.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "text": msg,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=15,
        )
        if res.status_code != 200:
            print(f"[Telegram] HTTP {res.status_code}: {res.text[:160]}")
        return res.status_code == 200
    except Exception as e:
        print(f"[Telegram] Send error: {e}")
        return False


# ================= MAIN PIPELINE =================
def main() -> None:
    if os.environ.get("SEND_TEST_PING", "").lower() == "true":
        try:
            ping = requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": "✅ Dual-Exchange Screener (BSE + NSE) is live and connected!",
                },
                timeout=15,
            )
            print(f"[Telegram Test Ping] HTTP {ping.status_code}: {ping.text[:140]}")
        except Exception as e:
            print(f"[Telegram Test Ping] Error: {e}")

    now_ts = time.time()
    min_valid_ts = now_ts - (MAX_FILING_AGE_HOURS * 3600)

    state = load_state(now_ts)
    seen_ids = state["seen_ids"]
    seen_fingerprints = state["seen_fingerprints"]

    bse_filings = fetch_bse_filings()
    nse_filings = fetch_nse_filings()

    # Merge & sort strictly EARLIEST timestamp first
    all_filings = sorted(bse_filings + nse_filings, key=lambda x: x["timestamp"])

    sent_count = 0
    gemini_calls = 0
    dedup_skipped = 0

    for item in all_filings:
        uid = item["unique_id"]
        if uid in seen_ids:
            continue

        if item["timestamp"] < min_valid_ts:
            seen_ids[uid] = now_ts
            continue

        is_vip = (item["symbol"] in VIP_WATCHLIST) or (item["scrip_code"] in VIP_WATCHLIST)
        category = detect_category(item["headline"])

        if not is_vip and (not category or is_routine_noise(item["headline"], category)):
            seen_ids[uid] = now_ts
            continue

        # Cross-exchange fingerprint: earliest exchange wins & locks it
        comp_key = normalize_company(item["company"])
        fingerprint = f"{comp_key}_{category or 'VIP'}"

        if comp_key and fingerprint in seen_fingerprints:
            seen_ids[uid] = now_ts
            dedup_skipped += 1
            continue

        if is_vip:
            ai_result = {"score": 10, "summary": "VIP Watchlist filing (auto-passed)."}
        else:
            if gemini_calls >= MAX_GEMINI_CALLS_PER_RUN:
                break
            if gemini_calls > 0:
                time.sleep(4.2)
            ai_result = evaluate_with_gemini(item)
            gemini_calls += 1

            if ai_result is None:
                print(f"[Retry Next Run] {item['exchange']} | {item['company']} — Gemini unavailable")
                continue

            print(f"[Score {ai_result['score']}/10] {item['exchange']} | {item['company']} — {ai_result['summary']}")
            if ai_result["score"] < MIN_IMPACT_SCORE:
                seen_ids[uid] = now_ts
                continue

        if send_telegram_alert(item, ai_result, is_vip, category):
            seen_ids[uid] = now_ts
            if comp_key:
                seen_fingerprints[fingerprint] = now_ts
            sent_count += 1
            time.sleep(1.0)

    save_state({"seen_ids": seen_ids, "seen_fingerprints": seen_fingerprints})
    print(
        f"Run complete | BSE: {len(bse_filings)} | NSE: {len(nse_filings)} | "
        f"AI Scored: {gemini_calls} | Cross-Exchange Deduped: {dedup_skipped} | Alerts Sent: {sent_count}"
    )


if __name__ == "__main__":
    main()
    
