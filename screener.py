import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
import html
import json
import os
import re
import signal
import time
from zoneinfo import ZoneInfo

from curl_cffi import requests as cffi_requests
import requests
from requests.adapters import HTTPAdapter

# ================= CONFIGURATION =================
TELEGRAM_BOT_TOKEN = os.environ["TELEGRAM_BOT_TOKEN"].strip()
TELEGRAM_CHAT_ID = os.environ["TELEGRAM_CHAT_ID"].strip()
GEMINI_API_KEY = os.environ["GEMINI_API_KEY"].strip()

IST = ZoneInfo("Asia/Kolkata")
STATE_FILE = os.environ.get("STATE_FILE", "state.json")

# Minimum Gemini Impact Score (1-10) required to trigger a Telegram alert
MIN_IMPACT_SCORE = int(os.environ.get("MIN_IMPACT_SCORE", "6"))

# Loop / Daemon settings
# LOOP_DURATION_SEC=0 runs once; set 550 in GitHub Actions for a ~9m10s continuous loop
LOOP_DURATION_SEC = int(os.environ.get("LOOP_DURATION_SEC", "0"))
POLL_INTERVAL_MARKET_SEC = int(os.environ.get("POLL_INTERVAL_SEC", "10"))
POLL_INTERVAL_OFF_MARKET_SEC = int(os.environ.get("POLL_INTERVAL_OFF_MARKET_SEC", "30"))
ENABLE_FLASH_EDIT = os.environ.get("ENABLE_FLASH_EDIT", "true").lower() == "true"

# Keep deduplication memory for 48 hours; ignore stale filings older than 12 hours
DEDUP_WINDOW_HOURS = 48
MAX_FILING_AGE_HOURS = 12

# Concurrency & rate-limit guards
MAX_GEMINI_CALLS_PER_POLL = 10
MAX_GEMINI_WORKERS = 4
REQUEST_TIMEOUT_SEC = 10

GEMINI_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-3.1-flash-lite",
    "gemini-3.6-flash",
]

# VIP Watchlist: Add BSE 6-digit Scrip Codes OR NSE Symbols (uppercase)
# Filings from these bypass keyword, noise, and AI score filters for instant alerts
VIP_WATCHLIST = {
    # "533278", "COALINDIA",
    # "500875", "ITC",
}

# Protected categories bypass routine noise filtering and fail-open if Gemini is unreachable
PROTECTED_CATEGORIES = {
    "BUYBACK",
    "BONUS_SPLIT",
    "DELISTING_OPEN_OFFER",
    "PHARMA_REGULATORY",
    "M_AND_A",
    "NEGATIVE_RISK",
}

# Tier-1 Flash categories fire an instant Telegram alert BEFORE Gemini runs,
# then edit the same message in-place ~2s later with the AI score and summary.
TIER1_FLASH_CATEGORIES = {
    "BUYBACK",
    "BONUS_SPLIT",
    "DELISTING_OPEN_OFFER",
    "PHARMA_REGULATORY",
    "MEGA_ORDER",
    "NEGATIVE_RISK",
}

# High-velocity Indian equity spike triggers (all compiled with word boundaries)
CATALYST_PATTERNS: dict[str, list[str]] = {
    "BUYBACK": [
        r"\bbuy[- ]?back\b",
        r"\btender offer\b",
        r"\bproposal (?:for|of) buy[- ]?back\b",
        r"\bconsider buy[- ]?back\b",
    ],
    "BONUS_SPLIT": [
        r"\bbonus (?:issue|share|shares|equity)\b",
        r"\bstock split\b",
        r"\bsub[- ]?division of (?:equity )?shares?\b",
        r"\bsplit of (?:equity )?shares?\b",
    ],
    "DELISTING_OPEN_OFFER": [
        r"\b(?:voluntary )?delisting\b",
        r"\bopen offer\b",
        r"\btakeover offer\b",
        r"\bpublic announcement\b.*\b(?:open offer|takeover)\b",
    ],
    "PHARMA_REGULATORY": [
        r"\busfda\b",
        r"\bfda approval\b",
        r"\banda approval\b",
        r"\b(?:final|tentative) approval\b.*\b(?:usfda|fda|anda)\b",
        r"\bestablishment inspection report\b",
        r"\beir received\b",
        r"\b(?:zero|nil) observations?\b",
        r"\b(?:no|voluntary|official) action indicated\b",
        r"\b(?:nai|vai|oai)\b.*\b(?:usfda|fda|inspection)\b",
        r"\bform 483\b",
        r"\bimport alert\b",
        r"\bwarning letter\b",
        r"\b(?:dcgi|cdsco|ema) approval\b",
        r"\bwho pre[- ]?qualification\b",
        r"\b(?:patent granted|grant of patent)\b",
        r"\bmarketing authorization\b",
    ],
    "MEGA_ORDER": [
        r"\bemerged as l[- ]?1\b",
        r"\bdeclared l[- ]?1\b",
        r"\bl[- ]?1 bidder\b",
        r"\blowest bidder\b",
        r"\bletter of (?:award|acceptance|intent)\b",
        r"\bloa\b",
        r"\bloi\b",
        r"\b(?:mega|large|significant|major|new|export|defence|defense) order\b",
        r"\border win\b",
        r"\bbagged\b",
        r"\b(?:awarded|received|receipt of|secures?|secured|wins?|won)\b.{0,40}\b(?:order|contract|project|tender)\b",
        r"\b(?:work|purchase|supply|epc|turnkey|rate) (?:order|contract)\b",
        r"\bempanelment\b",
    ],
    "NEGATIVE_RISK": [
        r"\bresignation of\b.{0,35}\b(?:md|ceo|cfo|managing director|chief executive|chief financial|statutory auditor|auditor)\b",
        r"\b(?:statutory )?auditor.{0,20}resign",
        r"\bsebi\b.{0,30}\b(?:order|ban|penalty|debar|restraint|show cause)\b",
        r"\b(?:search and seizure|income tax search|ed search|enforcement directorate|cbi raid)\b",
        r"\bdefault in payment\b",
        r"\binsolvency\b",
        r"\bcirp\b",
        r"\bnclt\b.{0,30}\badmitted\b",
        r"\b(?:plant shutdown|fire incident|explosion at plant|factory fire)\b",
        r"\bforensic audit\b",
        r"\bpledge.{0,20}invoked\b",
    ],
    "M_AND_A": [
        r"\b(?:acquisition of|to acquire|acquires?|acquired)\b",
        r"\b(?:merger|amalgamation|demerger|spin[- ]?off|hive[- ]?off)\b",
        r"\bscheme of arrangement\b",
        r"\b(?:stake sale|divestment|slump sale|strategic investment|controlling stake|majority stake)\b",
    ],
    "EXPANSION_CAPEX": [
        r"\bcommissioning\b",
        r"\bcommencement of commercial\b",
        r"\bcommercial (?:production|operation)\b",
        r"\b(?:new plant|new facility|capacity expansion|brownfield|greenfield|capex|capital expenditure)\b",
        r"\b(?:joint venture|definitive agreement|licensing agreement|exclusive agreement|technology transfer)\b",
        r"\b(?:pli scheme|production linked incentive|semiconductor|data cent(?:re|er))\b",
        r"\b(?:mou|memorandum of understanding|strategic partnership)\b",
    ],
    "FUNDRAISE": [
        r"\bqip\b",
        r"\bqualified institutional placement\b",
        r"\bpreferential (?:issue|allotment)\b",
        r"\brights issue\b",
        r"\bconvertible warrants?\b",
        r"\bfund[- ]?rais(?:e|ing)\b",
        r"\bfccb\b",
    ],
    "DIVIDEND": [
        r"\bspecial dividend\b",
    ],
    "EARNINGS_UPDATE": [
        r"\b(?:financial|quarterly|audited|unaudited) results\b",
        r"\boutcome of board meeting\b",
        r"\b(?:business|operational|quarterly) update\b",
        r"\b(?:highest ever|record revenue|record profit|all[- ]?time high)\b",
        r"\b(?:pre[- ]?sales|sales volume|order book)\b.{0,30}\b(?:crore|cr|growth|yoy)\b",
    ],
}

# Routine corporate noise dropped immediately (word-boundary safe so "egm" never matches "segment")
NOISE_PATTERNS: list[str] = [
    r"\btrading window\b",
    r"\bclosure of trading window\b",
    r"\bnewspaper (?:advertisement|publication|clipping)\b",
    r"\bloss of share certificate",
    r"\bduplicate share certificate",
    r"\bregulation 39\(3\)\b",
    r"\bregulation 74\(5\)\b",
    r"\bregulation 30\(5\)\b",
    r"\binvestor meet\b",
    r"\banalyst meet\b",
    r"\bschedule of analyst\b",
    r"\bearnings call\b",
    r"\bconference call\b",
    r"\btranscript\b",
    r"\baudio recording\b",
    r"\binvestor presentation\b",
    r"\bpostal ballot\b",
    r"\be[- ]?voting\b",
    r"\bvoting results\b",
    r"\bscrutinizer\b",
    r"\bagm\b",
    r"\begm\b",
    r"\bannual general meeting\b",
    r"\breconciliation of share capital\b",
    r"\bstatement of deviation\b",
    r"\bmonitoring agency report\b",
    r"\bbook closure\b",
    r"\brecord date\b",
    r"\bdemat\b",
    r"\bkyc\b",
    r"\bcredit rating\b",
    r"\besop\b",
    r"\ballotment of shares under esop\b",
    r"\bchange in rta\b",
    r"\bregistrar and share transfer agent\b",
    r"\bcompliance certificate\b",
    r"\bconfirmation certificate\b",
    r"\bcorporate governance report\b",
    r"\bshareholding pattern\b",
    r"\bgrievance redressal\b",
    r"\binvestor grievance\b",
    r"\bextinguishment of (?:equity )?shares\b",
    r"\brelated party transactions?\b",
]

# Pre-compile regexes once at module load for sub-millisecond matching
COMPILED_CATALYSTS: dict[str, re.Pattern] = {
    cat: re.compile("|".join(patterns), re.IGNORECASE)
    for cat, patterns in CATALYST_PATTERNS.items()
}
COMPILED_NOISE: re.Pattern = re.compile("|".join(NOISE_PATTERNS), re.IGNORECASE)
ROUTINE_SAST_RE = re.compile(r"\breg(?:ulation)?\.?\s*29\s*\((?:1|2)\)\b", re.IGNORECASE)
VALUE_SIGNAL_RE = re.compile(
    r"(?:₹|rs\.?|inr|usd|\$)\s*\d|\b\d+(?:\.\d+)?\s*(?:crore|cr|million|billion|mn|bn)\b|\bl[- ]?1\b|\bloa\b",
    re.IGNORECASE,
)

# Shared pooled HTTP session for Gemini + Telegram (reuses TLS keep-alive connections)
HTTP_SESSION = requests.Session()
_adapter = HTTPAdapter(pool_connections=12, pool_maxsize=12)
HTTP_SESSION.mount("https://", _adapter)
HTTP_SESSION.mount("http://", _adapter)

STOP_REQUESTED = False


def _handle_stop(signum, _frame):
    global STOP_REQUESTED
    STOP_REQUESTED = True
    print(f"[Runtime] Received signal {signum}, finishing current cycle cleanly...")


signal.signal(signal.SIGTERM, _handle_stop)
signal.signal(signal.SIGINT, _handle_stop)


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
    tmp_path = f"{STATE_FILE}.tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2)
        os.replace(tmp_path, STATE_FILE)
    except Exception as e:
        print(f"[State] Error saving {STATE_FILE}: {e}")


def normalize_company(name: str) -> str:
    s = name.lower()
    s = re.sub(r"\b(limited|ltd|pvt|private|india)\b", "", s)
    s = re.sub(r"[^a-z0-9]", "", s)
    return s


def detect_category(text: str) -> str | None:
    for cat, pattern in COMPILED_CATALYSTS.items():
        if pattern.search(text):
            return cat
    return None


def is_routine_noise(text: str, category: str | None = None) -> bool:
    if category in PROTECTED_CATEGORIES:
        return False
    return bool(COMPILED_NOISE.search(text))


def should_flash_immediately(filing: dict, category: str | None, is_vip: bool) -> bool:
    if not ENABLE_FLASH_EDIT:
        return False
    if is_vip:
        return True
    if category not in TIER1_FLASH_CATEGORIES:
        return False
    # Routine Reg 29(1)/29(2) mutual fund / promoter disclosures go through Gemini first
    if ROUTINE_SAST_RE.search(filing["headline"]):
        return False
    # For MEGA_ORDER, flash immediately only when an explicit value/L1/LOA signal is present
    if category == "MEGA_ORDER" and not VALUE_SIGNAL_RE.search(filing["headline"]):
        return False
    return True


def parse_bse_time(dt_str: str) -> float | None:
    if not dt_str:
        return None
    cleaned = dt_str.strip()
    for fmt in (
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%d-%m-%Y %H:%M:%S",
        "%d/%m/%Y %H:%M:%S",
    ):
        try:
            dt = datetime.strptime(cleaned[:26], fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except ValueError:
            continue
    return None


def parse_nse_time(dt_str: str) -> float | None:
    if not dt_str:
        return None
    cleaned = dt_str.strip()
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(cleaned, fmt).replace(tzinfo=IST)
            return dt.timestamp()
        except ValueError:
            continue
    return None


def is_market_hours(now_dt: datetime) -> bool:
    if now_dt.weekday() >= 5:
        return False
    hhmm = now_dt.hour * 100 + now_dt.minute
    return 845 <= hhmm <= 1600


class ExchangeClient:
    """Maintains warm persistent curl_cffi sessions for sub-second BSE + NSE polling."""

    BSE_WARMUP_HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
        "Sec-Fetch-Site": "none",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Dest": "document",
    }
    BSE_API_HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Referer": "https://www.bseindia.com/corporates/ann.html",
        "Origin": "https://www.bseindia.com",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Sec-Fetch-Site": "same-site",
        "Sec-Fetch-Mode": "cors",
        "Sec-Fetch-Dest": "empty",
    }
    NSE_HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
    }

    def __init__(self) -> None:
        self.bse_session: cffi_requests.Session | None = None
        self.bse_impersonate_idx = 0
        self.bse_impersonates = ("chrome", "chrome124", "safari15_5")
        self.nse_session: cffi_requests.Session | None = None

    def _reset_bse(self, rotate_impersonate: bool = False) -> None:
        if self.bse_session is not None:
            try:
                self.bse_session.close()
            except Exception:
                pass
            self.bse_session = None
        if rotate_impersonate:
            self.bse_impersonate_idx = (self.bse_impersonate_idx + 1) % len(self.bse_impersonates)

    def _ensure_bse_session(self) -> cffi_requests.Session:
        if self.bse_session is not None:
            return self.bse_session
        imp = self.bse_impersonates[self.bse_impersonate_idx]
        session = cffi_requests.Session(impersonate=imp)
        try:
            session.get(
                "https://www.bseindia.com/corporates/ann.html",
                headers=self.BSE_WARMUP_HEADERS,
                timeout=REQUEST_TIMEOUT_SEC,
            )
        except Exception as e:
            print(f"[BSE] Warmup ({imp}) warning: {e}")
        self.bse_session = session
        return session

    def _reset_nse(self) -> None:
        if self.nse_session is not None:
            try:
                self.nse_session.close()
            except Exception:
                pass
            self.nse_session = None

    def _ensure_nse_session(self) -> cffi_requests.Session:
        if self.nse_session is not None:
            return self.nse_session
        session = cffi_requests.Session(impersonate="chrome")
        try:
            session.get("https://www.nseindia.com/", headers=self.NSE_HEADERS, timeout=REQUEST_TIMEOUT_SEC)
            session.get(
                "https://www.nseindia.com/companies-listing/corporate-filings-announcements",
                headers=self.NSE_HEADERS,
                timeout=REQUEST_TIMEOUT_SEC,
            )
        except Exception as e:
            print(f"[NSE] Warmup warning: {e}")
        self.nse_session = session
        return session

    def fetch_bse_filings(self, pages: tuple[int, ...] = (1,)) -> list[dict]:
        today = datetime.now(IST).strftime("%Y%m%d")
        for attempt in range(2):
            session = self._ensure_bse_session()
            filings = []
            try:
                for page in pages:
                    url = (
                        f"https://api.bseindia.com/BseIndiaAPI/api/AnnSubCategoryGetData/w"
                        f"?pageno={page}&strCat=-1&strPrevDate={today}&strScrip=&strSearch=P"
                        f"&strToDate={today}&strType=C&subcategory=-1"
                    )
                    r = session.get(url, headers=self.BSE_API_HEADERS, timeout=REQUEST_TIMEOUT_SEC)
                    if r.status_code in (401, 403):
                        print(f"[BSE] HTTP {r.status_code} on page {page}, rotating session...")
                        self._reset_bse(rotate_impersonate=True)
                        filings = []
                        break
                    if r.status_code != 200:
                        print(f"[BSE] HTTP {r.status_code} on page {page}: {(r.text or '')[:140]}")
                        break
                    rows = r.json().get("Table", [])
                    if not rows:
                        break
                    now_fallback = time.time()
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
                        filed_ts = parse_bse_time(row.get("NEWS_DT") or row.get("DT_TM") or "") or now_fallback
                        dissem_ts = parse_bse_time(row.get("DissemDT") or "") or filed_ts
                        filings.append({
                            "exchange": "BSE",
                            "unique_id": f"BSE_{news_id}",
                            "company": company,
                            "code": code,
                            "headline": f"{headline} {more}".strip(),
                            "display_headline": headline,
                            "pdf_url": pdf_url,
                            "timestamp": dissem_ts,
                            "filed_ts": filed_ts,
                            "dissem_ts": dissem_ts,
                            "time_str": datetime.fromtimestamp(filed_ts, IST).strftime("%H:%M:%S IST"),
                        })
                if filings or attempt == 1:
                    return filings
            except Exception as e:
                print(f"[BSE] Error (attempt {attempt + 1}): {e}")
                self._reset_bse(rotate_impersonate=True)
        return []

    def fetch_nse_filings(self) -> list[dict]:
        url = "https://www.nseindia.com/api/corporate-announcements?index=equities"
        for attempt in range(2):
            session = self._ensure_nse_session()
            try:
                r = session.get(url, headers=self.NSE_HEADERS, timeout=REQUEST_TIMEOUT_SEC)
                if r.status_code in (401, 403):
                    print(f"[NSE] HTTP {r.status_code}, refreshing cookies...")
                    self._reset_nse()
                    time.sleep(0.5)
                    continue
                if r.status_code != 200:
                    print(f"[NSE] HTTP {r.status_code} (attempt {attempt + 1})")
                    continue
                rows = r.json()
                filings = []
                now_fallback = time.time()
                for row in rows:
                    seq_id = str(row.get("seq_id") or "").strip()
                    if not seq_id:
                        continue
                    company = (row.get("sm_name") or "").strip()
                    symbol = (row.get("symbol") or "").strip().upper()
                    desc = (row.get("desc") or "").strip()
                    att_text = (row.get("attchmntText") or "").strip()
                    att_file = (row.get("attchmntFile") or "").strip()
                    filed_ts = parse_nse_time(row.get("an_dt") or "") or now_fallback
                    dissem_ts = parse_nse_time(row.get("exchdisstime") or "") or filed_ts
                    filings.append({
                        "exchange": "NSE",
                        "unique_id": f"NSE_{seq_id}",
                        "company": company,
                        "code": symbol,
                        "headline": f"{desc} {att_text}".strip(),
                        "display_headline": desc or att_text[:140],
                        "pdf_url": att_file,
                        "timestamp": dissem_ts,
                        "filed_ts": filed_ts,
                        "dissem_ts": dissem_ts,
                        "time_str": datetime.fromtimestamp(filed_ts, IST).strftime("%H:%M:%S IST"),
                    })
                return filings
            except Exception as e:
                print(f"[NSE] Error (attempt {attempt + 1}): {e}")
                self._reset_nse()
        return []

    def close(self) -> None:
        self._reset_bse()
        self._reset_nse()


def evaluate_with_gemini(filing: dict, category: str | None) -> dict | None:
    prompt = f"""You are a fast Indian equities event-driven analyst screening live BSE/NSE filings for short-term price spikes.
Company: {filing['company']} ({filing['code']}) | {filing['exchange']} | Tag: {category or 'VIP'}
Text: {filing['headline'][:850]}

Return ONLY JSON:
{{"impact_score":<1-10>,"action":"<BULLISH|BEARISH|WATCH>","summary":"<1 crisp sentence with exact Rs/Cr value, % stake, L1/USFDA status, or key risk>"}}
Scoring: 8-10=immediate spike catalyst (large order/L1 vs size, USFDA approval/OAI, buyback, bonus/split, M&A/demerger, auditor/CEO exit, blowout update); 6-7=meaningful directional move; 1-5=routine/low-impact/minor disclosure."""

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.1,
            "maxOutputTokens": 180,
            "responseMimeType": "application/json",
        },
    }

    for model in GEMINI_MODELS:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={GEMINI_API_KEY}"
        try:
            r = HTTP_SESSION.post(url, json=payload, timeout=12)
            if r.status_code == 429:
                print(f"[GEMINI] 429 on {model}, trying fallback...")
                continue
            if r.status_code != 200:
                print(f"[GEMINI] {model} HTTP {r.status_code}: {r.text[:140]}")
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


def format_alert_text(
    filing: dict,
    category: str | None,
    ai_result: dict | None,
    is_vip: bool,
    is_flash_pending: bool = False,
) -> str:
    company = html.escape(filing["company"])
    code = html.escape(filing["code"])
    exchange = html.escape(filing["exchange"])
    headline = html.escape(filing["display_headline"][:240])
    tag = html.escape(category or "VIP")

    now_ts = time.time()
    bot_lag_s = max(0, int(now_ts - filing["dissem_ts"]))
    exch_lag_s = max(0, int(filing["dissem_ts"] - filing["filed_ts"]))
    timing_line = f"🕒 Filed {html.escape(filing['time_str'])} | Bot +{bot_lag_s}s"
    if exch_lag_s >= 5:
        timing_line += f" (Exch +{exch_lag_s}s)"

    if is_flash_pending:
        badge = "🚨 <b>VIP FLASH</b>" if is_vip else "⚡ <b>FLASH SPIKE ALERT</b>"
        header = f"{badge} | <b>{company}</b> ({code}) | {exchange}"
        meta = f"<b>Tag:</b> {tag} | <i>Scoring with AI...</i>"
        body = f"<b>Filing:</b> {headline}"
    elif ai_result:
        score = ai_result["impact_score"]
        action = html.escape(ai_result["action"])
        summary = html.escape(ai_result["summary"])
        badge = "🚨 <b>VIP</b> | " if is_vip else ""
        if score < MIN_IMPACT_SCORE and not is_vip:
            emoji = "⚪"
        elif action == "BULLISH":
            emoji = "🟢"
        elif action == "BEARISH":
            emoji = "🔴"
        else:
            emoji = "🟡"
        header = f"{badge}{emoji} <b>{company}</b> ({code}) | {exchange}"
        meta = f"<b>Score:</b> {score}/10 | <b>Bias:</b> {action} | <b>Tag:</b> {tag}"
        body = f"<b>AI Take:</b> {summary}\n<b>Filing:</b> {headline}"
    else:
        badge = "🚨 <b>VIP ALERT</b>" if is_vip else "⚡ <b>HIGH-SIGNAL FILING</b>"
        header = f"{badge} | <b>{company}</b> ({code}) | {exchange}"
        meta = f"<b>Tag:</b> {tag}"
        body = f"<b>Filing:</b> {headline}"

    link_line = f'\n📄 <a href="{html.escape(filing["pdf_url"])}">Open Official PDF</a>' if filing["pdf_url"] else ""
    return f"{header}\n{meta}\n{timing_line}\n\n{body}{link_line}"


def send_telegram_message(text: str) -> int | None:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        r = HTTP_SESSION.post(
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
            return r.json().get("result", {}).get("message_id")
        print(f"[TELEGRAM] sendMessage HTTP {r.status_code}: {r.text[:160]}")
    except Exception as e:
        print(f"[TELEGRAM] sendMessage error: {e}")
    return None


def edit_telegram_message(message_id: int, text: str) -> bool:
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/editMessageText"
    try:
        r = HTTP_SESSION.post(
            url,
            json={
                "chat_id": TELEGRAM_CHAT_ID,
                "message_id": message_id,
                "text": text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=REQUEST_TIMEOUT_SEC,
        )
        if r.status_code == 200:
            return True
        print(f"[TELEGRAM] editMessageText HTTP {r.status_code}: {r.text[:160]}")
    except Exception as e:
        print(f"[TELEGRAM] editMessageText error: {e}")
    return False


def send_test_ping(bse_count: int, nse_count: int, fetch_ms: int) -> None:
    if os.environ.get("SEND_TEST_PING", "").lower() != "true":
        return
    msg = (
        f"✅ <b>Exchange Filings Screener Test Ping</b>\n"
        f"BSE: {bse_count} | NSE: {nse_count} | Fetch: {fetch_ms}ms\n"
        f"Time: {datetime.now(IST).strftime('%d %b %Y, %H:%M:%S IST')}"
    )
    send_telegram_message(msg)


def run_single_poll(
    client: ExchangeClient,
    state: dict,
    is_first_poll: bool = False,
) -> tuple[int, int, bool]:
    now_ts = time.time()
    seen_ids = state["seen_ids"]
    seen_fps = state["seen_fingerprints"]
    age_cutoff = now_ts - (MAX_FILING_AGE_HOURS * 3600)
    bse_pages = (1, 2) if is_first_poll else (1,)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=2) as pool:
        bse_future = pool.submit(client.fetch_bse_filings, bse_pages)
        nse_future = pool.submit(client.fetch_nse_filings)
        bse_filings = bse_future.result()
        nse_filings = nse_future.result()
    fetch_ms = int((time.perf_counter() - t0) * 1000)

    if is_first_poll:
        send_test_ping(len(bse_filings), len(nse_filings), fetch_ms)

    all_filings = bse_filings + nse_filings
    all_filings.sort(key=lambda x: x["timestamp"], reverse=True)

    candidates: list[dict] = []
    state_dirty = False

    for item in all_filings:
        uid = item["unique_id"]
        if uid in seen_ids:
            continue

        if item["timestamp"] < age_cutoff:
            seen_ids[uid] = now_ts
            state_dirty = True
            continue

        is_vip = item["code"] in VIP_WATCHLIST
        category = detect_category(item["headline"])

        if not is_vip and is_routine_noise(item["headline"], category):
            seen_ids[uid] = now_ts
            state_dirty = True
            continue

        if not is_vip and not category:
            seen_ids[uid] = now_ts
            state_dirty = True
            continue

        comp_key = normalize_company(item["company"])
        fp = f"{comp_key}_{category or 'VIP'}" if comp_key else ""
        if fp and fp in seen_fps:
            seen_ids[uid] = now_ts
            state_dirty = True
            continue

        candidates.append({
            "item": item,
            "category": category,
            "is_vip": is_vip,
            "fp": fp,
            "flash_msg_id": None,
        })

    # Cap per-poll Gemini calls WITHOUT marking overflow items as seen (deferred to next 10s poll)
    batch = candidates[:MAX_GEMINI_CALLS_PER_POLL]
    deferred = len(candidates) - len(batch)
    if deferred > 0:
        print(f"[Queue] Deferring {deferred} filings to next poll (preserving zero-drop guarantee)")

    if not batch:
        print(
            f"[Poll] {datetime.now(IST).strftime('%H:%M:%S IST')} | "
            f"BSE:{len(bse_filings)} NSE:{len(nse_filings)} ({fetch_ms}ms) | 0 new catalysts"
        )
        return 0, 0, state_dirty

    # Phase 1: Instant Flash Alert for Tier-1 spike triggers (sub-second after fetch)
    alerts_sent = 0
    for c in batch:
        if should_flash_immediately(c["item"], c["category"], c["is_vip"]):
            flash_text = format_alert_text(
                c["item"], c["category"], None, c["is_vip"], is_flash_pending=True
            )
            msg_id = send_telegram_message(flash_text)
            if msg_id:
                c["flash_msg_id"] = msg_id
                alerts_sent += 1

    # Phase 2: Score entire batch in parallel with Gemini
    gemini_calls = len(batch)
    with ThreadPoolExecutor(max_workers=min(MAX_GEMINI_WORKERS, len(batch))) as pool:
        future_map = {
            pool.submit(evaluate_with_gemini, c["item"], c["category"]): c
            for c in batch
        }
        for fut in as_completed(future_map):
            c = future_map[fut]
            item = c["item"]
            category = c["category"]
            is_vip = c["is_vip"]
            fp = c["fp"]
            ai_result = fut.result()

            if c["flash_msg_id"]:
                # Upgrade the Flash alert in-place with Gemini score & summary
                updated_text = format_alert_text(item, category, ai_result, is_vip)
                edit_telegram_message(c["flash_msg_id"], updated_text)
            else:
                should_alert = (
                    is_vip
                    or (ai_result is not None and ai_result["impact_score"] >= MIN_IMPACT_SCORE)
                    or (ai_result is None and category in PROTECTED_CATEGORIES)
                )
                if should_alert:
                    text = format_alert_text(item, category, ai_result, is_vip)
                    if send_telegram_message(text):
                        alerts_sent += 1

            seen_ids[item["unique_id"]] = time.time()
            if fp:
                seen_fps[fp] = time.time()
            state_dirty = True

    print(
        f"[Poll] {datetime.now(IST).strftime('%H:%M:%S IST')} | "
        f"BSE:{len(bse_filings)} NSE:{len(nse_filings)} ({fetch_ms}ms) | "
        f"Gemini:{gemini_calls} Alerts:{alerts_sent}"
    )
    return gemini_calls, alerts_sent, state_dirty


def main() -> None:
    parser = argparse.ArgumentParser(description="Low-latency Dual Exchange (BSE + NSE) Filings Screener")
    parser.add_argument(
        "--daemon",
        action="store_true",
        help="Run continuously forever (for always-on VM/container hosting)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=LOOP_DURATION_SEC,
        help="Run a warm polling loop for N seconds (0 = single poll)",
    )
    args = parser.parse_args()

    run_start = time.time()
    mode = "DAEMON" if args.daemon else (f"LOOP({args.duration}s)" if args.duration > 0 else "SINGLE")
    print(f"=== Screener started [{mode}] at {datetime.now(IST).strftime('%Y-%m-%d %H:%M:%S IST')} ===")

    state = load_state(run_start)
    client = ExchangeClient()
    total_gemini = 0
    total_alerts = 0
    any_dirty = False
    poll_num = 0

    try:
        while not STOP_REQUESTED:
            poll_num += 1
            tick_start = time.time()
            g_calls, a_sent, dirty = run_single_poll(client, state, is_first_poll=(poll_num == 1))
            total_gemini += g_calls
            total_alerts += a_sent
            if dirty:
                any_dirty = True
                save_state(state)

            if not args.daemon:
                if args.duration <= 0:
                    break
                elapsed = time.time() - run_start
                if elapsed >= args.duration:
                    break

            now_ist = datetime.now(IST)
            interval = POLL_INTERVAL_MARKET_SEC if is_market_hours(now_ist) else POLL_INTERVAL_OFF_MARKET_SEC
            sleep_for = max(1.0, interval - (time.time() - tick_start))
            if not args.daemon and args.duration > 0:
                remaining = args.duration - (time.time() - run_start)
                if remaining <= 1.0:
                    break
                sleep_for = min(sleep_for, remaining)
            time.sleep(sleep_for)
    finally:
        client.close()
        if any_dirty:
            save_state(state)
        print(
            f"=== Screener complete | Polls:{poll_num} | "
            f"Gemini:{total_gemini} | Alerts:{total_alerts} ==="
        )


if __name__ == "__main__":
    main()
