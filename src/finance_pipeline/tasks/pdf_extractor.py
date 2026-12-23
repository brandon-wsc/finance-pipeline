from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from pathlib import Path

import pymupdf
from openai import OpenAI
from prefect import get_run_logger, task

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.models import (
    DownloadedReport,
    ExtractedReportPayload,
    ExtractedSignal,
    ReportListing,
)

MIN_EXTRACTED_CHARS = 80

SYSTEM_PROMPT = """You are a senior cross-market equity research analyst.
Given the first 2-3 pages of a Korean brokerage research report (from Naver Finance), extract a structured JSON object for a US-focused investment database.

Rules:
1. Return ONLY valid JSON matching the exact schema below.
2. Write `english_summary`, `key_catalysts`, `risks`, `relationship`, and `tags` in clear, concise English.
3. `as_of_period` should capture the main reporting or forecast period discussed (e.g. "2026Q4", "FY2026", "2026-12"). If unclear, use the report's YYYY-MM.
4. For `us_links`, identify relevant US-listed equity tickers (uppercase, e.g. NVDA, MU, AVGO, TSM, AMAT, LRCX, AAPL, TSLA, MSFT, etc.) that are explicitly mentioned or have a direct supply-chain, customer, or peer readthrough from this Korean report.
5. Each `us_links` entry MUST have:
   - `us_ticker`: uppercase US stock ticker (1-5 letters, or BRK.B style)
   - `mapping_type`: one of "explicit", "codename_inferred", "supply_chain_prior", "sector_readthrough"
   - `confidence`: float between 0.0 and 1.0
   - `impact_direction`: one of "positive", "negative", "neutral", "mixed" (specific to THAT US ticker)
   - `relationship`: concise description (e.g. "HBM3E key supplier to Nvidia AI GPUs")
   - `evidence_quote`: short verbatim snippet or faithful translated quote from the report supporting the link.
6. If there are no credible US ticker links, return an empty `us_links` list. Do NOT invent unsupported tickers.

JSON schema:
{
  "broker": "string",
  "rating": "string or null",
  "target_price_krw": "integer or null",
  "as_of_period": "string or null",
  "key_catalysts": ["string"],
  "risks": ["string"],
  "tags": ["string"],
  "english_summary": "string",
  "us_links": [
    {
      "us_ticker": "string",
      "mapping_type": "explicit | codename_inferred | supply_chain_prior | sector_readthrough",
      "confidence": 0.0,
      "impact_direction": "positive | negative | neutral | mixed",
      "relationship": "string",
      "evidence_quote": "string"
    }
  ]
}
"""


def extract_pdf_text(pdf_path: Path, max_pages: int = 3) -> tuple[str, int]:
    if max_pages < 1:
        raise ValueError("max_pages must be >= 1")
    with pymupdf.open(pdf_path) as doc:
        pages_to_read = min(len(doc), max_pages)
        chunks: list[str] = []
        for idx in range(pages_to_read):
            page = doc.load_page(idx)
            text = page.get_text("text")
            if isinstance(text, str) and text.strip():
                chunks.append(f"--- PAGE {idx + 1} ---\n{text.strip()}")
        return "\n\n".join(chunks), pages_to_read


def quarantine_pdf(pdf_path: Path, quarantine_dir: Path, reason: str) -> Path:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    dest = quarantine_dir / pdf_path.name
    if pdf_path.exists():
        shutil.move(str(pdf_path), str(dest))
    reason_file = quarantine_dir / f"{pdf_path.stem}.reason.txt"
    reason_file.write_text(f"{reason}\n", encoding="utf-8")
    return dest


def _build_user_prompt(listing: ReportListing, pdf_text: str) -> str:
    return (
        f"Report Metadata:\n"
        f"- doc_id: {listing.doc_id}\n"
        f"- report_type: {listing.report_type}\n"
        f"- subject_name: {listing.subject_name}\n"
        f"- krx_code: {listing.krx_code or 'N/A'}\n"
        f"- title: {listing.title}\n"
        f"- broker: {listing.broker}\n"
        f"- published_date: {listing.published_date}\n\n"
        f"Extracted Text (first pages):\n{pdf_text[:18000]}"
    )


def call_llm_extractor(
    listing: ReportListing,
    pdf_text: str,
    settings: Settings,
) -> ExtractedReportPayload:
    api_key = settings.resolved_llm_api_key()
    if not api_key:
        raise RuntimeError(
            "LLM_API_KEY (or OPENAI_API_KEY) is required to run PDF LLM extraction."
        )

    client = OpenAI(
        api_key=api_key,
        base_url=settings.resolved_llm_base_url(),
    )
    response = client.chat.completions.create(
        model=settings.llm_model,
        temperature=0.1,
        response_format={"type": "json_object"},
        messages=[
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": _build_user_prompt(listing, pdf_text)},
        ],
    )
    content = response.choices[0].message.content
    if not content:
        raise ValueError(f"LLM returned empty content for {listing.doc_id}")
    parsed = json.loads(content)
    if not parsed.get("broker"):
        parsed["broker"] = listing.broker
    if not parsed.get("as_of_period"):
        parsed["as_of_period"] = listing.published_date[:7]
    return ExtractedReportPayload.model_validate(parsed)


ExtractorFn = Callable[[ReportListing, str, Settings], ExtractedReportPayload]


@task(name="extract-report-signal", retries=2, retry_delay_seconds=5)
def extract_report_signal(
    downloaded: DownloadedReport,
    max_pages: int | None = None,
    quarantine_dir: Path | None = None,
    extractor_fn: ExtractorFn | None = None,
) -> ExtractedSignal | None:
    logger = get_run_logger()
    settings = get_settings()
    pages_limit = settings.pdf_max_pages if max_pages is None else max_pages
    q_dir = quarantine_dir or settings.quarantine_pdf_dir

    try:
        pdf_text, pages_read = extract_pdf_text(downloaded.pdf_path, max_pages=pages_limit)
    except Exception as exc:
        logger.warning("Quarantining unreadable PDF %s: %s", downloaded.listing.doc_id, exc)
        quarantine_pdf(downloaded.pdf_path, q_dir, f"pymupdf_error: {exc}")
        return None

    non_ws_len = len("".join(pdf_text.split()))
    if non_ws_len < MIN_EXTRACTED_CHARS:
        logger.warning(
            "Quarantining scanned/empty PDF %s (%d non-whitespace chars)",
            downloaded.listing.doc_id,
            non_ws_len,
        )
        quarantine_pdf(
            downloaded.pdf_path,
            q_dir,
            f"empty_or_scanned_pdf: only {non_ws_len} non-whitespace chars",
        )
        return None

    extract_callable = extractor_fn or call_llm_extractor
    payload = extract_callable(downloaded.listing, pdf_text, settings)

    return ExtractedSignal(
        listing=downloaded.listing,
        extracted=payload,
        page_count_extracted=pages_read,
    )
