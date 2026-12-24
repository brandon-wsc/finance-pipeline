from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from finance_pipeline.flows import kr_research
from finance_pipeline.models import (
    DownloadedReport,
    ExtractedReportPayload,
    ExtractedSignal,
    ReportListing,
    UpsertSummary,
)
from finance_pipeline.tasks.naver_fetcher import NaverRateLimitError


def _listing(nid: str) -> ReportListing:
    return ReportListing(
        report_type="company",
        nid=nid,
        doc_id=f"kr_company_{nid}",
        krx_code="000660",
        subject_name="SK하이닉스",
        title=f"Report {nid}",
        broker="TestBroker",
        published_date="2026-12-24",
        published_at=datetime(2026, 12, 24, tzinfo=UTC),
        detail_url=f"https://stock.naver.com/research/company/{nid}",
        pdf_url=f"https://stock.pstatic.net/{nid}.pdf",
    )


def test_pipeline_skips_existing_and_trips_circuit_breaker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    listings = [_listing("1"), _listing("2"), _listing("3"), _listing("4"), _listing("5")]
    downloaded_calls: list[str] = []
    upserted_docs: list[str] = []

    monkeypatch.setattr(kr_research, "get_run_logger", lambda: logging.getLogger("test"))
    monkeypatch.setattr(kr_research, "seed_kr_us_adr_map", lambda **_kw: 8)
    monkeypatch.setattr(kr_research, "fetch_naver_listings", lambda **_kw: listings)
    monkeypatch.setattr(
        kr_research,
        "get_existing_doc_ids",
        lambda _db, _ids: {"kr_company_1"},
    )

    def fake_download(listing: ReportListing, raw_dir: Path | None = None) -> DownloadedReport:
        downloaded_calls.append(listing.doc_id)
        if listing.nid in {"3", "4"}:
            raise NaverRateLimitError(429, listing.detail_url)
        pdf = (raw_dir or tmp_path) / f"{listing.doc_id}.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        return DownloadedReport(listing=listing, pdf_path=pdf, size_bytes=9)

    def fake_extract(
        downloaded: DownloadedReport, **_kw: Any
    ) -> tuple[ExtractedSignal | None, str | None]:
        return (
            ExtractedSignal(
                listing=downloaded.listing,
                extracted=ExtractedReportPayload(
                    broker="TestBroker",
                    english_summary="Summary",
                ),
                total_pages=2,
                page_count_extracted=2,
            ),
            None,
        )

    def fake_upsert(signals: list[ExtractedSignal], **_kw: Any) -> UpsertSummary:
        upserted_docs.extend(s.listing.doc_id for s in signals)
        return UpsertSummary(signals_upserted=len(signals))

    monkeypatch.setattr(kr_research, "download_report_pdf", fake_download)
    monkeypatch.setattr(kr_research, "extract_report_signal", fake_extract)
    monkeypatch.setattr(kr_research, "upsert_signals", fake_upsert)

    summary = kr_research._run_kr_research_pipeline(
        report_types=["company"],
        pages=1,
        max_pdfs=5,
        force_reprocess=False,
        database_url="postgresql://unused",
    )

    assert summary.skipped_existing_count == 1
    assert summary.skipped_download_count == 2
    assert summary.signals_upserted == 1
    assert upserted_docs == ["kr_company_2"]
    # Circuit breaker stopped after 2 consecutive 429s (3 & 4), so listing 5 was never attempted
    assert downloaded_calls == ["kr_company_2", "kr_company_3", "kr_company_4"]
