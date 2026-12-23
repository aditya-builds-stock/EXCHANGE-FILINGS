import io
import os
import requests
from pypdf import PdfReader
from google import genai
from google.genai import types

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
_client = genai.Client(api_key=GEMINI_API_KEY) if GEMINI_API_KEY else None

SYSTEM_PROMPT = """You are an Indian equity trader's filing parser.
Extract ONLY hard numbers and actionable facts from the NSE/BSE filing in 1 to 2 short lines (max 25 words total).

STRICT RULES:
- NEVER mention SEBI, Regulation 30/20/42, LODR, "company informs", or generic legal text.
- Output plain text bullets or a single crisp line. No markdown headers.
- Category-specific focus:
  * ORDER WIN: Order value (₹ Cr), client name, execution period.
  * BUYBACK: Total size (₹ Cr), Tender vs Open Market, buyback price (₹), record date.
  * RESULTS: Revenue & PAT (₹ Cr) with YoY % change, EBITDA margin %.
  * ACQUISITION / MERGER / DEMERGER: Target name, % stake acquired, deal value (₹ Cr), share swap ratio.
  * OTHER: Only the core financial number/catalyst.
- If the PDF has no concrete numbers or is unreadable, reply exactly: NONE"""


def extract_pdf_text(pdf_url: str, max_pages: int = 3, max_chars: int = 4500) -> str:
    if not pdf_url:
        return ""
    try:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
            "Referer": "https://www.bseindia.com/",
        }
        r = requests.get(pdf_url, headers=headers, timeout=4)
        if r.status_code != 200 or not r.content.startswith(b"%PDF"):
            return ""
        reader = PdfReader(io.BytesIO(r.content))
        chunks = []
        for page in reader.pages[:max_pages]:
            txt = page.extract_text() or ""
            if txt.strip():
                chunks.append(txt.strip())
        return "\n".join(chunks)[:max_chars]
    except Exception:
        return ""


def get_filing_hit(pdf_url: str, category: str) -> str:
    """Returns a 1-2 line numeric summary or empty string on timeout/failure."""
    if not _client or not pdf_url:
        return ""
    text = extract_pdf_text(pdf_url)
    if len(text) < 40:
        return ""
    try:
        resp = _client.models.generate_content(
            model="gemini-2.5-flash-lite",
            contents=f"Category: {category}\n\nFiling text:\n{text}",
            config=types.GenerateContentConfig(
                system_instruction=SYSTEM_PROMPT,
                temperature=0.0,
                max_output_tokens=90,
            ),
        )
        summary = (resp.text or "").strip()
        if not summary or summary.upper() == "NONE":
            return ""
        # Enforce max 2 lines
        lines = [ln.strip() for ln in summary.splitlines() if ln.strip()][:2]
        return "\n".join(lines)
    except Exception:
        return ""
