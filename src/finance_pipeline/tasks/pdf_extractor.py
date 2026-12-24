from __future__ import annotations

import json
import logging
import re
import shutil
from collections.abc import Callable, Sequence
from pathlib import Path

from openai import OpenAI
from prefect import get_run_logger, task
from prefect.exceptions import MissingContextError
from pydantic import ValidationError

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.errors import LLMSystemicError
from finance_pipeline.models import (
    DownloadedReport,
    ExtractedReportPayload,
    ExtractedSignal,
    RawChunk,
    ReportListing,
    SignalChunk,
    USLinkCandidate,
)
from finance_pipeline.tasks.chunker import (
    PageMarkdown,
    chunk_preserving_tables,
    extract_pdf_pages_markdown,
)
from finance_pipeline.tasks.embeddings import call_openai_with_retry, embed_texts

MIN_EXTRACTED_CHARS = 80
MAX_SUMMARY_PROMPT_CHARS = 36_000
DISTILL_BATCH_SIZE = 6
_US_SIGNAL_HINT_RE = re.compile(
    r"\b(?:NVIDIA|NVDA|AMD|INTC|MU|Micron|AVGO|Broadcom|TSM|TSMC|AAPL|Apple|TSLA|Tesla|MSFT|GOOGL|AMZN|META|AMAT|LRCX|ASML|QCOM|HBM|ADR|NYSE|NASDAQ|US)\b",
    re.IGNORECASE,
)

SYSTEM_PROMPT = """You are a senior cross-market equity research analyst.
Given a Korean brokerage research report (from Naver Finance, covering all non-disclosure pages), extract a structured JSON object for a US-focused investment database.

Rules:
1. Return ONLY valid JSON matching the exact schema below.
2. Write `english_summary`, `key_catalysts`, `risks`, `relationship`, and `tags` in clear, concise English.
3. `as_of_period` should capture the main reporting or forecast period discussed (e.g. "2026Q4", "FY2026", "2026-12"). If unclear, use the report's YYYY-MM.
4. For `us_links`, identify relevant US-listed equity tickers (uppercase, e.g. NVDA, MU, AVGO, TSM, AMAT, LRCX, AAPL, TSLA, MSFT, etc.) that are explicitly mentioned or have a direct supply-chain, customer, or peer readthrough from this Korean report.
5. Each `us_links` entry MUST have:
   - `us_ticker`: uppercase US stock ticker (1-5 letters, or BRK.B style)
   - `mapping_type`: one of "explicit", "codename_inferred", "supply_chain_prior", "sector_readthrough" (never emit "adr_1to1")
   - `confidence`: float between 0.0 and 1.0
   - `impact_direction`: one of "positive", "negative", "neutral", "mixed" (specific to THAT US ticker)
   - `relationship`: concise description (e.g. "HBM3E key supplier to Nvidia AI GPUs")
   - `evidence_quote`: short faithful English summary/quote from the report supporting the link.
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

DISTILL_CHUNKS_SYSTEM_PROMPT = """You are a financial research analyst preparing English RAG knowledge chunks from Korean broker report excerpts.

Rules:
1. Return ONLY valid JSON: {"chunks": [{"chunk_index": 0, "english_content": "..."}]}.
2. For each input chunk, distill its substantive financial facts, thesis points, supply-chain readthroughs, and numeric metrics into concise, clear English.
3. Do NOT output verbatim Korean text. Preserve exact numbers, units (e.g. KRW bn, %, YoY, QoQ), forecast periods, and ticker/company names.
4. When a chunk contains a financial table, represent key rows/columns as a compact English-labeled Markdown table so numeric retrieval remains accurate.
5. Keep the exact `chunk_index` for every input item. If a chunk contains only boilerplate/headers with no substantive data, return an empty string for `english_content`.
"""


def extract_pdf_text(pdf_path: Path, max_pages: int = 0) -> tuple[str, int]:
    """Compatibility helper returning joined Markdown text and extracted page count."""
    pages, _ = extract_pdf_pages_markdown(pdf_path, max_pages=max_pages)
    chunks = [f"--- PAGE {p.page_number} ---\n{p.markdown}" for p in pages]
    return "\n\n".join(chunks), len(pages)


def quarantine_pdf(pdf_path: Path, quarantine_dir: Path, reason: str) -> Path:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    dest = quarantine_dir / pdf_path.name
    if pdf_path.exists():
        shutil.move(str(pdf_path), str(dest))
    reason_file = quarantine_dir / f"{pdf_path.stem}.reason.txt"
    reason_file.write_text(f"{reason}\n", encoding="utf-8")
    return dest


def select_report_text_for_summary(
    pages: Sequence[PageMarkdown],
    max_chars: int = MAX_SUMMARY_PROMPT_CHARS,
) -> str:
    """Assemble full-report text within token budget, prioritizing early, table, and US-linked pages."""
    rendered = [(p.page_number, f"--- PAGE {p.page_number} ---\n{p.markdown}", p) for p in pages]
    full_text = "\n\n".join(block for _, block, _ in rendered)
    if len(full_text) <= max_chars:
        return full_text

    selected_nums: set[int] = set()
    budget = max_chars

    def try_add(page_num: int, block: str) -> None:
        nonlocal budget
        if page_num in selected_nums or len(block) > budget:
            return
        selected_nums.add(page_num)
        budget -= len(block) + 2

    # Tier 1: opening pages (1-3)
    for page_num, block, _ in rendered:
        if page_num <= 3:
            try_add(page_num, block)
    # Tier 2: pages with US mentions or financial tables
    for page_num, block, page in rendered:
        if page.has_table or _US_SIGNAL_HINT_RE.search(page.markdown):
            try_add(page_num, block)
    # Tier 3: remaining pages in order
    for page_num, block, _ in rendered:
        try_add(page_num, block)

    ordered = [block for page_num, block, _ in rendered if page_num in selected_nums]
    return "\n\n".join(ordered)[:max_chars]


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
        f"Extracted Full Report Text:\n{pdf_text[:MAX_SUMMARY_PROMPT_CHARS]}"
    )


def _sanitize_llm_links(links: list[USLinkCandidate]) -> list[USLinkCandidate]:
    sanitized: list[USLinkCandidate] = []
    for link in links:
        if link.mapping_type == "adr_1to1":
            sanitized.append(link.model_copy(update={"mapping_type": "explicit"}))
        else:
            sanitized.append(link)
    return sanitized


def call_llm_extractor(
    listing: ReportListing,
    pdf_text: str,
    settings: Settings,
) -> ExtractedReportPayload:
    api_key = settings.resolved_llm_api_key()
    if not api_key:
        raise LLMSystemicError(
            "LLM_API_KEY (or OPENAI_API_KEY) is required to run PDF LLM extraction."
        )

    client = OpenAI(
        api_key=api_key,
        base_url=settings.resolved_llm_base_url(),
        max_retries=0,
    )
    user_prompt = _build_user_prompt(listing, pdf_text)
    response = call_openai_with_retry(
        lambda: client.chat.completions.create(
            model=settings.llm_model,
            temperature=0.1,
            response_format={"type": "json_object"},
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
        ),
        operation="chat.completions.create",
    )
    content = response.choices[0].message.content
    if not content:
        raise ValueError(f"LLM returned empty content for {listing.doc_id}")
    parsed = json.loads(content)
    if not isinstance(parsed, dict):
        raise ValueError(f"LLM returned non-object JSON for {listing.doc_id}")
    if not parsed.get("broker"):
        parsed["broker"] = listing.broker
    if not parsed.get("as_of_period"):
        parsed["as_of_period"] = listing.published_month
    payload = ExtractedReportPayload.model_validate(parsed)
    return payload.model_copy(update={"us_links": _sanitize_llm_links(payload.us_links)})


def format_chunk_context_header(
    listing: ReportListing,
    extracted: ExtractedReportPayload,
    page_number: int,
) -> str:
    """Build a Contextual Retrieval prefix with look-ahead-safe metadata and US tickers."""
    krx_part = f" ({listing.krx_code})" if listing.krx_code else ""
    period = extracted.as_of_period or listing.published_month
    tickers = sorted({link.us_ticker for link in extracted.us_links})
    us_part = f" | Linked US: {', '.join(tickers)}" if tickers else ""
    return (
        f"[{listing.published_date} | KR: {listing.subject_name}{krx_part} "
        f"| Broker: {extracted.broker} | Period: {period} | Page {page_number}{us_part}]"
    )


def distill_chunks_to_english(
    listing: ReportListing,
    extracted: ExtractedReportPayload,
    raw_chunks: Sequence[RawChunk],
    settings: Settings,
) -> list[tuple[RawChunk, str]]:
    """Distill full-page Korean chunks into derived English passages (ADR-0001 / Boundary #1)."""
    if not raw_chunks:
        return []

    api_key = settings.resolved_llm_api_key()
    if not api_key:
        raise LLMSystemicError(
            "LLM_API_KEY (or OPENAI_API_KEY) is required to distill report chunks."
        )

    client = OpenAI(
        api_key=api_key,
        base_url=settings.resolved_llm_base_url(),
        max_retries=0,
    )
    distilled: list[tuple[RawChunk, str]] = []

    for start in range(0, len(raw_chunks), DISTILL_BATCH_SIZE):
        batch = raw_chunks[start : start + DISTILL_BATCH_SIZE]
        batch_payload = [
            {
                "chunk_index": chunk.chunk_index,
                "page_number": chunk.page_number,
                "has_table": chunk.has_table,
                "text": chunk.content,
            }
            for chunk in batch
        ]
        user_msg = (
            f"Report: {listing.title} ({listing.subject_name}, {listing.published_date})\n"
            f"Distill these chunks to concise English:\n"
            f"{json.dumps(batch_payload, ensure_ascii=False)}"
        )
        response = call_openai_with_retry(
            lambda msg=user_msg: client.chat.completions.create(
                model=settings.llm_model,
                temperature=0.1,
                response_format={"type": "json_object"},
                messages=[
                    {"role": "system", "content": DISTILL_CHUNKS_SYSTEM_PROMPT},
                    {"role": "user", "content": msg},
                ],
            ),
            operation="chat.completions.create(distill)",
        )
        content = response.choices[0].message.content
        if not content:
            continue
        parsed = json.loads(content)
        items = parsed.get("chunks") if isinstance(parsed, dict) else []
        by_idx: dict[int, str] = {}
        if isinstance(items, list):
            for item in items:
                if isinstance(item, dict) and "chunk_index" in item:
                    text = str(item.get("english_content") or "").strip()
                    if text:
                        by_idx[int(item["chunk_index"])] = text

        for chunk in batch:
            english_body = by_idx.get(chunk.chunk_index, "").strip()
            if not english_body:
                continue
            header = format_chunk_context_header(listing, extracted, chunk.page_number)
            distilled.append((chunk, f"{header}\n{english_body}"))

    return distilled


ExtractorFn = Callable[[ReportListing, str, Settings], ExtractedReportPayload]
ChunkDistillerFn = Callable[
    [ReportListing, ExtractedReportPayload, Sequence[RawChunk], Settings],
    list[tuple[RawChunk, str]],
]
EmbedFn = Callable[[Sequence[str], Settings], list[list[float]]]


def _get_logger() -> logging.Logger | logging.LoggerAdapter[logging.Logger]:
    try:
        return get_run_logger()
    except MissingContextError:
        return logging.getLogger(__name__)


def _maybe_quarantine_local(pdf_path: Path, quarantine_dir: Path | None, reason: str) -> None:
    if quarantine_dir is not None:
        quarantine_pdf(pdf_path, quarantine_dir, reason)


@task(name="extract-report-signal")
def extract_report_signal(
    downloaded: DownloadedReport,
    max_pages: int | None = None,
    quarantine_dir: Path | None = None,
    extractor_fn: ExtractorFn | None = None,
    chunk_distiller_fn: ChunkDistillerFn | None = None,
    embed_fn: EmbedFn | None = None,
) -> tuple[ExtractedSignal | None, str | None]:
    """Parse all non-disclosure pages, extract signal metadata, distill English chunks, and embed."""
    logger = _get_logger()
    settings = get_settings()
    pages_limit = settings.pdf_max_pages if max_pages is None else max_pages
    q_dir = quarantine_dir if quarantine_dir is not None else settings.quarantine_pdf_dir

    try:
        pages, total_pages = extract_pdf_pages_markdown(
            downloaded.pdf_path,
            max_pages=pages_limit,
        )
    except Exception as exc:
        reason = f"pdf_parse_error: {exc}"
        logger.warning("Quarantining unreadable PDF %s: %s", downloaded.listing.doc_id, reason)
        _maybe_quarantine_local(downloaded.pdf_path, q_dir, reason)
        return None, reason

    joined_text = "\n\n".join(p.markdown for p in pages)
    non_ws_len = len("".join(joined_text.split()))
    if non_ws_len < MIN_EXTRACTED_CHARS:
        reason = f"empty_or_scanned_pdf: only {non_ws_len} non-whitespace chars"
        logger.warning("Quarantining scanned/empty PDF %s (%s)", downloaded.listing.doc_id, reason)
        _maybe_quarantine_local(downloaded.pdf_path, q_dir, reason)
        return None, reason

    summary_input = select_report_text_for_summary(pages)
    extract_callable = extractor_fn or call_llm_extractor
    distill_callable = chunk_distiller_fn or distill_chunks_to_english
    try:
        payload = extract_callable(downloaded.listing, summary_input, settings)
        raw_chunks = chunk_preserving_tables(
            pages,
            max_tokens=settings.chunk_max_tokens,
            overlap_tokens=settings.chunk_overlap_tokens,
        )
        distilled_pairs = distill_callable(downloaded.listing, payload, raw_chunks, settings)
    except (json.JSONDecodeError, ValidationError, ValueError) as exc:
        reason = f"llm_invalid_output: {exc}"
        logger.warning(
            "Quarantining %s due to invalid LLM output: %s",
            downloaded.listing.doc_id,
            reason,
        )
        _maybe_quarantine_local(downloaded.pdf_path, q_dir, reason)
        return None, reason

    # Guarantee at least one derived summary chunk if all chunk distillations came back empty
    if not distilled_pairs and payload.english_summary.strip():
        fallback_chunk = RawChunk(
            page_number=pages[0].page_number,
            chunk_index=0,
            has_table=False,
            content=payload.english_summary.strip(),
        )
        header = format_chunk_context_header(downloaded.listing, payload, pages[0].page_number)
        distilled_pairs = [(fallback_chunk, f"{header}\n{payload.english_summary.strip()}")]

    embed_callable = embed_fn or embed_texts
    contents = [content for _, content in distilled_pairs]
    vectors = embed_callable(contents, settings) if contents else []

    signal_chunks = [
        SignalChunk(
            page_number=raw_chunk.page_number,
            chunk_index=idx,
            has_table=raw_chunk.has_table,
            content=content,
            embedding=vec,
        )
        for idx, ((raw_chunk, content), vec) in enumerate(zip(distilled_pairs, vectors, strict=True))
    ]

    return (
        ExtractedSignal(
            listing=downloaded.listing,
            extracted=payload,
            total_pages=total_pages,
            page_count_extracted=len(pages),
            chunks=signal_chunks,
        ),
        None,
    )
