from __future__ import annotations

import argparse
import logging
import tempfile
from collections.abc import Sequence
from contextlib import nullcontext
from pathlib import Path

from prefect import flow, get_run_logger

from finance_pipeline.config import get_settings
from finance_pipeline.db.seed import seed_kr_us_adr_map
from finance_pipeline.errors import (
    LLMSystemicError,
    LLMTransientError,
    NaverRateLimitError,
    NaverTransientError,
    SystemicIngestionError,
)
from finance_pipeline.models import ExtractedSignal, ReportListing, ReportType, UpsertSummary
from finance_pipeline.tasks.naver_fetcher import (
    download_report_pdf,
    fetch_naver_listings,
    polite_sleep,
    shared_http_client,
)
from finance_pipeline.tasks.pdf_extractor import (
    ChunkDistillerFn,
    EmbedFn,
    ExtractorFn,
    extract_report_signal,
)
from finance_pipeline.tasks.upsert_signals import (
    get_existing_doc_ids,
    record_quarantine,
    upsert_signals,
)

MAX_CONSECUTIVE_RATE_LIMITS = 2
MAX_CONSECUTIVE_LLM_FAILURES = 2

LoggerLike = logging.Logger | logging.LoggerAdapter[logging.Logger]


def _interleave_listings(
    buckets: Sequence[Sequence[ReportListing]],
    limit: int,
) -> list[ReportListing]:
    """Interleave across report_types so small max_pdfs samples all requested types."""
    selected: list[ReportListing] = []
    idx = 0
    while len(selected) < limit:
        added_any = False
        for bucket in buckets:
            if idx < len(bucket) and len(selected) < limit:
                selected.append(bucket[idx])
                added_any = True
        if not added_any:
            break
        idx += 1
    return selected


def _fetch_all_listings(
    report_types: Sequence[ReportType],
    pages: int,
    delay_seconds: float,
    logger: LoggerLike,
) -> tuple[list[list[ReportListing]], list[str]]:
    """Fetch listings for each report_type, isolating per-type failures so healthy types proceed."""
    listings_by_type: list[list[ReportListing]] = []
    systemic_errors: list[str] = []

    for idx, report_type in enumerate(report_types):
        if idx > 0:
            polite_sleep(delay_seconds)
        try:
            listings = fetch_naver_listings(report_type=report_type, pages=pages)
        except Exception as exc:
            reason = f"Listing fetch failed for {report_type}: {exc}"
            logger.error(reason)
            systemic_errors.append(reason)
            continue
        logger.info("Fetched %d %s listings (pages=%d).", len(listings), report_type, pages)
        if not listings:
            reason = f"Listing fetch returned 0 listings for {report_type}"
            logger.error(reason)
            systemic_errors.append(reason)
            continue
        listings_by_type.append(listings)

    return listings_by_type, systemic_errors


def _flush_pending_signals(
    pending_signals: list[ExtractedSignal],
    total_summary: UpsertSummary,
    database_url: str,
) -> None:
    if not pending_signals:
        return
    batch_summary = upsert_signals(signals=list(pending_signals), database_url=database_url)
    pending_signals.clear()
    total_summary.signals_upserted += batch_summary.signals_upserted
    total_summary.links_upserted += batch_summary.links_upserted
    total_summary.chunks_upserted += batch_summary.chunks_upserted
    total_summary.signal_ids.extend(batch_summary.signal_ids)


def _process_selected_listings(
    *,
    selected: Sequence[ReportListing],
    existing_doc_ids: set[str],
    force_reprocess: bool,
    work_dir: Path,
    database_url: str,
    upsert_batch_size: int,
    total_summary: UpsertSummary,
    systemic_errors: list[str],
    logger: LoggerLike,
    extractor_fn: ExtractorFn | None,
    chunk_distiller_fn: ChunkDistillerFn | None,
    embed_fn: EmbedFn | None,
) -> None:
    pending_signals: list[ExtractedSignal] = []
    consecutive_rate_limits = 0
    consecutive_llm_failures = 0

    try:
        for listing in selected:
            if not force_reprocess and listing.doc_id in existing_doc_ids:
                total_summary.skipped_existing_count += 1
                logger.info("Skipping already-ingested/quarantined %s", listing.doc_id)
                continue

            try:
                downloaded, download_quarantine_reason = download_report_pdf(
                    listing=listing,
                    raw_dir=work_dir,
                )
            except NaverRateLimitError as exc:
                consecutive_rate_limits += 1
                total_summary.skipped_download_count += 1
                logger.warning(
                    "Naver rate limit on %s (%d/%d): %s",
                    listing.doc_id,
                    consecutive_rate_limits,
                    MAX_CONSECUTIVE_RATE_LIMITS,
                    exc,
                )
                if consecutive_rate_limits >= MAX_CONSECUTIVE_RATE_LIMITS:
                    reason = (
                        f"Naver rate-limit circuit breaker tripped after "
                        f"{consecutive_rate_limits} consecutive 403/429 responses"
                    )
                    logger.error(reason)
                    systemic_errors.append(reason)
                    break
                continue
            except NaverTransientError as exc:
                total_summary.skipped_download_count += 1
                logger.warning(
                    "Transient Naver error on %s; skipping without quarantine: %s",
                    listing.doc_id,
                    exc,
                )
                continue

            consecutive_rate_limits = 0
            if downloaded is None:
                total_summary.quarantined_count += 1
                record_quarantine(
                    database_url,
                    listing,
                    download_quarantine_reason or "unknown_download_failure",
                )
                continue

            try:
                signal, quarantine_reason = extract_report_signal(
                    downloaded=downloaded,
                    extractor_fn=extractor_fn,
                    chunk_distiller_fn=chunk_distiller_fn,
                    embed_fn=embed_fn,
                )
            except LLMSystemicError as exc:
                reason = f"Systemic LLM/embedding error on {listing.doc_id}: {exc}"
                logger.error(reason)
                systemic_errors.append(reason)
                break
            except LLMTransientError as exc:
                consecutive_llm_failures += 1
                total_summary.skipped_download_count += 1
                logger.warning(
                    "Transient LLM/embedding error on %s (%d/%d): %s",
                    listing.doc_id,
                    consecutive_llm_failures,
                    MAX_CONSECUTIVE_LLM_FAILURES,
                    exc,
                )
                if consecutive_llm_failures >= MAX_CONSECUTIVE_LLM_FAILURES:
                    reason = (
                        f"LLM/embedding circuit breaker tripped after "
                        f"{consecutive_llm_failures} consecutive transient failures"
                    )
                    logger.error(reason)
                    systemic_errors.append(reason)
                    break
                continue

            if signal is None:
                total_summary.quarantined_count += 1
                record_quarantine(
                    database_url,
                    listing,
                    quarantine_reason or "unknown_extraction_failure",
                )
                continue

            consecutive_llm_failures = 0
            pending_signals.append(signal)
            if len(pending_signals) >= upsert_batch_size:
                _flush_pending_signals(pending_signals, total_summary, database_url)
    finally:
        _flush_pending_signals(pending_signals, total_summary, database_url)


def _run_kr_research_pipeline(
    *,
    report_types: Sequence[ReportType],
    pages: int,
    max_pdfs: int,
    force_reprocess: bool = False,
    database_url: str | None = None,
    extractor_fn: ExtractorFn | None = None,
    chunk_distiller_fn: ChunkDistillerFn | None = None,
    embed_fn: EmbedFn | None = None,
) -> UpsertSummary:
    """Core pipeline execution shared by the Prefect flow and deterministic tests."""
    logger = get_run_logger()
    settings = get_settings()
    resolved_db_url = database_url or settings.database_url

    seeded = seed_kr_us_adr_map(database_url=resolved_db_url)
    logger.info("Verified schema and seeded %d kr_us_adr_map rows.", seeded)

    total_summary = UpsertSummary()

    with shared_http_client():
        listings_by_type, systemic_errors = _fetch_all_listings(
            report_types=report_types,
            pages=pages,
            delay_seconds=settings.naver_request_delay_seconds,
            logger=logger,
        )
        selected = _interleave_listings(listings_by_type, max_pdfs)

        existing_doc_ids: set[str] = set()
        if not force_reprocess and selected:
            existing_doc_ids = get_existing_doc_ids(
                resolved_db_url,
                [item.doc_id for item in selected],
            )

        dir_ctx = (
            nullcontext(str(settings.raw_pdf_dir))
            if settings.raw_pdf_dir is not None
            else tempfile.TemporaryDirectory(prefix="kr_research_")
        )
        with dir_ctx as work_dir_str:
            _process_selected_listings(
                selected=selected,
                existing_doc_ids=existing_doc_ids,
                force_reprocess=force_reprocess,
                work_dir=Path(work_dir_str),
                database_url=resolved_db_url,
                upsert_batch_size=settings.upsert_batch_size,
                total_summary=total_summary,
                systemic_errors=systemic_errors,
                logger=logger,
                extractor_fn=extractor_fn,
                chunk_distiller_fn=chunk_distiller_fn,
                embed_fn=embed_fn,
            )

    logger.info(
        "Flow complete: %d signals, %d US links, %d chunks upserted; "
        "%d skipped existing, %d skipped download, %d quarantined; %d systemic errors.",
        total_summary.signals_upserted,
        total_summary.links_upserted,
        total_summary.chunks_upserted,
        total_summary.skipped_existing_count,
        total_summary.skipped_download_count,
        total_summary.quarantined_count,
        len(systemic_errors),
    )
    if systemic_errors:
        raise SystemicIngestionError(systemic_errors, summary=total_summary)
    return total_summary


@flow(name="kr-research-flow", timeout_seconds=1800)
def kr_research_flow(
    report_types: list[ReportType] | None = None,
    pages: int = 1,
    max_pdfs: int = 5,
    force_reprocess: bool = False,
) -> UpsertSummary:
    """Ingest Korean broker research reports from Naver Finance into Neon PostgreSQL + pgvector."""
    resolved_types: list[ReportType] = (
        list(report_types) if report_types is not None else ["company", "industry"]
    )
    return _run_kr_research_pipeline(
        report_types=resolved_types,
        pages=pages,
        max_pdfs=max_pdfs,
        force_reprocess=force_reprocess,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the KR broker research Prefect flow.")
    parser.add_argument(
        "--report-types",
        nargs="+",
        choices=("company", "industry"),
        default=["company", "industry"],
    )
    parser.add_argument("--pages", type=int, default=1)
    parser.add_argument("--max-pdfs", type=int, default=5)
    parser.add_argument(
        "--force-reprocess",
        action="store_true",
        help="Re-download, re-distill, and overwrite reports already stored in Postgres.",
    )
    args = parser.parse_args()

    summary = kr_research_flow(
        report_types=list(args.report_types),
        pages=args.pages,
        max_pdfs=args.max_pdfs,
        force_reprocess=args.force_reprocess,
    )
    print(summary.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
