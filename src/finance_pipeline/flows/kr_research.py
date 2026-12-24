from __future__ import annotations

import argparse
import tempfile
from collections.abc import Sequence
from contextlib import nullcontext
from pathlib import Path

from prefect import flow, get_run_logger

from finance_pipeline.config import get_settings
from finance_pipeline.db.seed import seed_kr_us_adr_map
from finance_pipeline.models import ExtractedSignal, ReportListing, ReportType, UpsertSummary
from finance_pipeline.tasks.naver_fetcher import (
    NaverRateLimitError,
    download_report_pdf,
    fetch_naver_listings,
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

    listings_by_type: list[list[ReportListing]] = []
    for report_type in report_types:
        listings = fetch_naver_listings(report_type=report_type, pages=pages)
        logger.info("Fetched %d %s listings (pages=%d).", len(listings), report_type, pages)
        listings_by_type.append(listings)

    selected = _interleave_listings(listings_by_type, max_pdfs)

    existing_doc_ids: set[str] = set()
    if not force_reprocess and selected:
        existing_doc_ids = get_existing_doc_ids(
            resolved_db_url,
            [item.doc_id for item in selected],
        )

    extracted_signals: list[ExtractedSignal] = []
    skipped_existing = 0
    skipped_download = 0
    quarantined_count = 0
    consecutive_rate_limits = 0

    dir_ctx = (
        nullcontext(str(settings.raw_pdf_dir))
        if settings.raw_pdf_dir is not None
        else tempfile.TemporaryDirectory(prefix="kr_research_")
    )
    with dir_ctx as work_dir_str:
        work_dir = Path(work_dir_str)
        for listing in selected:
            if not force_reprocess and listing.doc_id in existing_doc_ids:
                skipped_existing += 1
                logger.info("Skipping already-ingested %s", listing.doc_id)
                continue

            try:
                downloaded = download_report_pdf(listing=listing, raw_dir=work_dir)
            except NaverRateLimitError as exc:
                consecutive_rate_limits += 1
                skipped_download += 1
                logger.warning(
                    "Naver rate limit on %s (%d/%d): %s",
                    listing.doc_id,
                    consecutive_rate_limits,
                    MAX_CONSECUTIVE_RATE_LIMITS,
                    exc,
                )
                if consecutive_rate_limits >= MAX_CONSECUTIVE_RATE_LIMITS:
                    logger.warning(
                        "Circuit breaker tripped after %d consecutive Naver 403/429 responses; "
                        "stopping remaining downloads and upserting %d extracted signals.",
                        consecutive_rate_limits,
                        len(extracted_signals),
                    )
                    break
                continue

            consecutive_rate_limits = 0
            if downloaded is None:
                skipped_download += 1
                continue

            signal, quarantine_reason = extract_report_signal(
                downloaded=downloaded,
                extractor_fn=extractor_fn,
                chunk_distiller_fn=chunk_distiller_fn,
                embed_fn=embed_fn,
            )
            if signal is None:
                quarantined_count += 1
                record_quarantine(
                    resolved_db_url,
                    listing,
                    quarantine_reason or "unknown_extraction_failure",
                )
                continue
            extracted_signals.append(signal)

    summary = upsert_signals(signals=extracted_signals, database_url=resolved_db_url)
    summary.skipped_existing_count = skipped_existing
    summary.skipped_download_count = skipped_download
    summary.quarantined_count = quarantined_count
    logger.info(
        "Flow complete: %d signals, %d US links, %d chunks upserted; "
        "%d skipped existing, %d skipped download, %d quarantined.",
        summary.signals_upserted,
        summary.links_upserted,
        summary.chunks_upserted,
        summary.skipped_existing_count,
        summary.skipped_download_count,
        summary.quarantined_count,
    )
    return summary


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
