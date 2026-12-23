from __future__ import annotations

import argparse

from prefect import flow, get_run_logger

from finance_pipeline.config import get_settings
from finance_pipeline.db.seed import seed_kr_us_adr_map
from finance_pipeline.models import ExtractedSignal, ReportListing, ReportType, UpsertSummary
from finance_pipeline.tasks.naver_fetcher import download_report_pdf, fetch_naver_listings
from finance_pipeline.tasks.pdf_extractor import ExtractorFn, extract_report_signal
from finance_pipeline.tasks.upsert_signals import upsert_signals


@flow(name="kr-research-flow")
def kr_research_flow(
    report_types: tuple[ReportType, ...] = ("company", "industry"),
    pages: int = 1,
    max_pdfs: int = 5,
    database_url: str | None = None,
    extractor_fn: ExtractorFn | None = None,
) -> UpsertSummary:
    """Ingest Korean broker research reports from Naver Finance into PostgreSQL."""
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

    # Interleave across report_types so small max_pdfs samples all requested types
    selected: list[ReportListing] = []
    idx = 0
    while len(selected) < max_pdfs:
        added_any = False
        for bucket in listings_by_type:
            if idx < len(bucket) and len(selected) < max_pdfs:
                selected.append(bucket[idx])
                added_any = True
        if not added_any:
            break
        idx += 1
    extracted_signals: list[ExtractedSignal] = []
    quarantined_count = 0

    for listing in selected:
        downloaded = download_report_pdf(listing=listing)
        if downloaded is None:
            quarantined_count += 1
            continue
        signal = extract_report_signal(
            downloaded=downloaded,
            extractor_fn=extractor_fn,
        )
        if signal is None:
            quarantined_count += 1
            continue
        extracted_signals.append(signal)

    summary = upsert_signals(signals=extracted_signals, database_url=resolved_db_url)
    summary.quarantined_count = quarantined_count
    logger.info(
        "Flow complete: %d signals upserted, %d US links upserted, %d skipped/quarantined.",
        summary.signals_upserted,
        summary.links_upserted,
        summary.quarantined_count,
    )
    return summary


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
    args = parser.parse_args()

    summary = kr_research_flow(
        report_types=tuple(args.report_types),
        pages=args.pages,
        max_pdfs=args.max_pdfs,
    )
    print(summary.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
