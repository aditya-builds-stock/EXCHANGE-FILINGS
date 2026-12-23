import io
import os
from curl_cffi import requests as cf_requests
from pypdf import PdfReader
from google import genai
from google.genai import types

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
_client = genai.Client(api_key=GEMINI_API_KEY) if GEMINI_API_KEY else None

SYSTEM_PROMPT = """You are an Indian equity trader's filing parser.
Extract ONLY hard numbers and actionable facts from the NSE/BSE filing in 1 to 2 short lines (max 25 words total).

STRICT RULES:
- NEVER mention SEBI, Regulation 30/20/42, LODR, "company informs", or generic legal text.
- Output plain text (1 or 2 short lines). No markdown headers or bullet asterisks.
- Category-specific focus:
  * ORDER WIN: Order value (₹ Cr), client name, execution period.
  * BUYBACK: Total size (₹ Cr), Tender vs Open Market, buyback price (₹), record date.
  * RESULTS: Revenue & PAT (₹ Cr) with YoY % change, EBITDA margin %.
  * ACQUISITION / MERGER / DEMERGER: Target name, % stake acquired, deal value (₹ Cr), share swap ratio.
  * OTHER: Only the core financial number/catalyst.
- If the PDF has no concrete numbers or is unreadable, reply exactly: NONE"""


def download_pdf(pdf_url: str) -> bytes:
    if not pdf_url:
        return b""
    try:
        referer = "https://www.nseindia.com/" if "nseindia" in pdf_url.lower() else "https://www.bseindia.com/"
        r = cf_requests.get(
            pdf_url,
            impersonate="chrome",
            headers={"Referer": referer, "Accept": "application/pdf,*/*"},
            timeout=8,
        )
        if r.status_code == 200 and r.content.startswith(b"%PDF"):
            return r.content
        print(f"[AI PDF] Download failed HTTP {r.status_code} ({len(r.content)} bytes)")
        return b""
    except Exception as e:
        print(f"[AI PDF] Download error: {e}")
        return b""


def extract_text_fast(pdf_bytes: bytes, max_pages: int = 3, max_chars: int = 4500) -> str:
    try:
        reader = PdfReader(io.BytesIO(pdf_bytes))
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

    pdf_bytes = download_pdf(pdf_url)
    if not pdf_bytes or len(pdf_bytes) > 8 * 1024 * 1024:
        return ""

    text = extract_text_fast(pdf_bytes)
    try:
        if len(text) >= 40:
            contents = f"Category: {category}\n\nFiling text:\n{text}"
        else:
            # Scanned image PDF fallback: pass raw PDF bytes directly to Gemini
            contents = [
                types.Part.from_bytes(data=pdf_bytes, mime_type="application/pdf"),
                f"Category: {category}. Extract the 1-2 line numeric summary.",
            ]

        resp = _client.models.generate_content(
            model="gemini-2.5-flash-lite",
            contents=contents,
            config=types.GenerateContentConfig(
                system_instruction=SYSTEM_PROMPT,
                temperature=0.0,
                max_output_tokens=90,
            ),
        )
        summary = (resp.text or "").strip()
        if not summary or summary.upper() == "NONE":
            return ""
        lines = [ln.strip() for ln in summary.splitlines() if ln.strip()][:2]
        return "\n".join(lines)
    except Exception as e:
        print(f"[AI GEMINI] Error: {e}")
        return ""
