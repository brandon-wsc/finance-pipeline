from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from finance_pipeline.config import Settings
from finance_pipeline.errors import (
    LLMSystemicError,
    LLMTransientError,
    NaverRateLimitError,
    NaverTransientError,
    SystemicIngestionError,
)
from finance_pipeline.flows import kr_research
from finance_pipeline.models import (
    DownloadedReport,
    ExtractedReportPayload,
    ExtractedSignal,
    ReportListing,
    ReportType,
    UpsertSummary,
)


def _listing(nid: str, report_type: ReportType = "company") -> ReportListing:
    return ReportListing(
        report_type=report_type,
        nid=nid,
        doc_id=f"kr_{report_type}_{nid}",
        krx_code="000660" if report_type == "company" else None,
        subject_name="SK하이닉스" if report_type == "company" else "반도체",
        title=f"Report {nid}",
        broker="TestBroker",
        published_date="2026-12-24",
        published_at=datetime(2026, 12, 24, tzinfo=UTC),
        detail_url=f"https://stock.naver.com/research/{report_type}/{nid}",
        pdf_url=f"https://stock.pstatic.net/{nid}.pdf",
    )


def _make_signal(downloaded: DownloadedReport) -> ExtractedSignal:
    return ExtractedSignal(
        listing=downloaded.listing,
        extracted=ExtractedReportPayload(
            broker="TestBroker",
            english_summary="Summary",
        ),
        total_pages=2,
        page_count_extracted=2,
    )


def _patch_common(
    monkeypatch: pytest.MonkeyPatch,
    *,
    upsert_batch_size: int = 5,
) -> None:
    monkeypatch.setattr(kr_research, "get_run_logger", lambda: logging.getLogger("test"))
    monkeypatch.setattr(kr_research, "seed_kr_us_adr_map", lambda **_kw: 8)
    monkeypatch.setattr(kr_research, "polite_sleep", lambda _s: 0.0)
    monkeypatch.setattr(
        kr_research,
        "get_settings",
        lambda: Settings(
            _env_file=None,  # type: ignore[call-arg]
            UPSERT_BATCH_SIZE=upsert_batch_size,
            NAVER_REQUEST_DELAY_SECONDS=0.0,
        ),
    )


def test_pipeline_skips_existing_flushes_and_raises_on_naver_circuit_breaker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _patch_common(monkeypatch)
    listings = [_listing("1"), _listing("2"), _listing("3"), _listing("4"), _listing("5")]
    downloaded_calls: list[str] = []
    upserted_docs: list[str] = []

    monkeypatch.setattr(kr_research, "fetch_naver_listings", lambda **_kw: listings)
    monkeypatch.setattr(
        kr_research,
        "get_existing_doc_ids",
        lambda _db, _ids: {"kr_company_1"},
    )

    def fake_download(
        listing: ReportListing, raw_dir: Path | None = None
    ) -> tuple[DownloadedReport | None, str | None]:
        downloaded_calls.append(listing.doc_id)
        if listing.nid in {"3", "4"}:
            raise NaverRateLimitError(429, listing.detail_url)
        pdf = (raw_dir or tmp_path) / f"{listing.doc_id}.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        return DownloadedReport(listing=listing, pdf_path=pdf, size_bytes=9), None

    def fake_extract(
        downloaded: DownloadedReport, **_kw: Any
    ) -> tuple[ExtractedSignal | None, str | None]:
        return _make_signal(downloaded), None

    def fake_upsert(signals: list[ExtractedSignal], **_kw: Any) -> UpsertSummary:
        upserted_docs.extend(s.listing.doc_id for s in signals)
        return UpsertSummary(signals_upserted=len(signals))

    monkeypatch.setattr(kr_research, "download_report_pdf", fake_download)
    monkeypatch.setattr(kr_research, "extract_report_signal", fake_extract)
    monkeypatch.setattr(kr_research, "upsert_signals", fake_upsert)

    with pytest.raises(SystemicIngestionError) as exc_info:
        kr_research._run_kr_research_pipeline(
            report_types=["company"],
            pages=1,
            max_pdfs=5,
            force_reprocess=False,
            database_url="postgresql://unused",
        )

    summary = exc_info.value.summary
    assert summary.skipped_existing_count == 1
    assert summary.skipped_download_count == 2
    assert summary.signals_upserted == 1
    assert upserted_docs == ["kr_company_2"]
    assert downloaded_calls == ["kr_company_2", "kr_company_3", "kr_company_4"]
    assert any("circuit breaker" in r for r in exc_info.value.reasons)


def test_pipeline_quarantines_permanent_download_defect_and_skips_transient(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _patch_common(monkeypatch)
    listings = [_listing("1"), _listing("2"), _listing("3")]
    quarantined: list[tuple[str, str]] = []
    upserted_docs: list[str] = []

    monkeypatch.setattr(kr_research, "fetch_naver_listings", lambda **_kw: listings)
    monkeypatch.setattr(kr_research, "get_existing_doc_ids", lambda _db, _ids: set())
    monkeypatch.setattr(
        kr_research,
        "record_quarantine",
        lambda _db, listing, reason: quarantined.append((listing.doc_id, reason)),
    )

    def fake_download(
        listing: ReportListing, raw_dir: Path | None = None
    ) -> tuple[DownloadedReport | None, str | None]:
        if listing.nid == "1":
            return None, "invalid_pdf_magic"
        if listing.nid == "2":
            raise NaverTransientError(listing.detail_url, "HTTP 504")
        pdf = (raw_dir or tmp_path) / f"{listing.doc_id}.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        return DownloadedReport(listing=listing, pdf_path=pdf, size_bytes=9), None

    monkeypatch.setattr(kr_research, "download_report_pdf", fake_download)
    monkeypatch.setattr(
        kr_research,
        "extract_report_signal",
        lambda downloaded, **_kw: (_make_signal(downloaded), None),
    )

    def fake_upsert(signals: list[ExtractedSignal], **_kw: Any) -> UpsertSummary:
        upserted_docs.extend(s.listing.doc_id for s in signals)
        return UpsertSummary(signals_upserted=len(signals))

    monkeypatch.setattr(kr_research, "upsert_signals", fake_upsert)

    summary = kr_research._run_kr_research_pipeline(
        report_types=["company"],
        pages=1,
        max_pdfs=3,
        database_url="postgresql://unused",
    )

    assert summary.quarantined_count == 1
    assert summary.skipped_download_count == 1
    assert summary.signals_upserted == 1
    assert quarantined == [("kr_company_1", "invalid_pdf_magic")]
    assert upserted_docs == ["kr_company_3"]


def test_pipeline_flushes_in_micro_batches_and_accumulates_summary(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _patch_common(monkeypatch, upsert_batch_size=2)
    listings = [_listing(str(i)) for i in range(1, 6)]
    batch_sizes: list[int] = []
    next_id = {"v": 1}

    monkeypatch.setattr(kr_research, "fetch_naver_listings", lambda **_kw: listings)
    monkeypatch.setattr(kr_research, "get_existing_doc_ids", lambda _db, _ids: set())

    def fake_download(
        listing: ReportListing, raw_dir: Path | None = None
    ) -> tuple[DownloadedReport | None, str | None]:
        pdf = (raw_dir or tmp_path) / f"{listing.doc_id}.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        return DownloadedReport(listing=listing, pdf_path=pdf, size_bytes=9), None

    monkeypatch.setattr(kr_research, "download_report_pdf", fake_download)
    monkeypatch.setattr(
        kr_research,
        "extract_report_signal",
        lambda downloaded, **_kw: (_make_signal(downloaded), None),
    )

    def fake_upsert(signals: list[ExtractedSignal], **_kw: Any) -> UpsertSummary:
        n = len(signals)
        batch_sizes.append(n)
        ids = list(range(next_id["v"], next_id["v"] + n))
        next_id["v"] += n
        return UpsertSummary(
            signals_upserted=n,
            links_upserted=n * 2,
            chunks_upserted=n * 3,
            signal_ids=ids,
        )

    monkeypatch.setattr(kr_research, "upsert_signals", fake_upsert)

    summary = kr_research._run_kr_research_pipeline(
        report_types=["company"],
        pages=1,
        max_pdfs=5,
        database_url="postgresql://unused",
    )

    assert batch_sizes == [2, 2, 1]
    assert summary.signals_upserted == 5
    assert summary.links_upserted == 10
    assert summary.chunks_upserted == 15
    assert summary.signal_ids == [1, 2, 3, 4, 5]


def test_pipeline_flushes_before_raising_on_llm_systemic_and_transient_breaker(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _patch_common(monkeypatch, upsert_batch_size=5)
    listings = [_listing("1"), _listing("2"), _listing("3"), _listing("4")]
    upserted_docs: list[str] = []

    monkeypatch.setattr(kr_research, "fetch_naver_listings", lambda **_kw: listings)
    monkeypatch.setattr(kr_research, "get_existing_doc_ids", lambda _db, _ids: set())

    def fake_download(
        listing: ReportListing, raw_dir: Path | None = None
    ) -> tuple[DownloadedReport | None, str | None]:
        pdf = (raw_dir or tmp_path) / f"{listing.doc_id}.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        return DownloadedReport(listing=listing, pdf_path=pdf, size_bytes=9), None

    def fake_upsert(signals: list[ExtractedSignal], **_kw: Any) -> UpsertSummary:
        upserted_docs.extend(s.listing.doc_id for s in signals)
        return UpsertSummary(signals_upserted=len(signals))

    monkeypatch.setattr(kr_research, "download_report_pdf", fake_download)
    monkeypatch.setattr(kr_research, "upsert_signals", fake_upsert)

    # Case 1: LLMSystemicError breaks immediately and flushes report 1
    def extract_systemic(
        downloaded: DownloadedReport, **_kw: Any
    ) -> tuple[ExtractedSignal | None, str | None]:
        if downloaded.listing.nid == "2":
            raise LLMSystemicError("HTTP 401 unauthorized")
        return _make_signal(downloaded), None

    monkeypatch.setattr(kr_research, "extract_report_signal", extract_systemic)
    with pytest.raises(SystemicIngestionError) as exc_sys:
        kr_research._run_kr_research_pipeline(
            report_types=["company"],
            pages=1,
            max_pdfs=4,
            database_url="postgresql://unused",
        )
    assert exc_sys.value.summary.signals_upserted == 1
    assert upserted_docs == ["kr_company_1"]

    # Case 2: 2 consecutive LLMTransientErrors trip circuit breaker and flush report 1
    upserted_docs.clear()
    attempted_extract: list[str] = []

    def extract_transient(
        downloaded: DownloadedReport, **_kw: Any
    ) -> tuple[ExtractedSignal | None, str | None]:
        attempted_extract.append(downloaded.listing.doc_id)
        if downloaded.listing.nid in {"2", "3"}:
            raise LLMTransientError("429 exhausted")
        return _make_signal(downloaded), None

    monkeypatch.setattr(kr_research, "extract_report_signal", extract_transient)
    with pytest.raises(SystemicIngestionError) as exc_tr:
        kr_research._run_kr_research_pipeline(
            report_types=["company"],
            pages=1,
            max_pdfs=4,
            database_url="postgresql://unused",
        )
    assert exc_tr.value.summary.signals_upserted == 1
    assert upserted_docs == ["kr_company_1"]
    assert attempted_extract == ["kr_company_1", "kr_company_2", "kr_company_3"]


def test_pipeline_partial_report_type_failure_still_upserts_healthy_type(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _patch_common(monkeypatch)
    upserted_docs: list[str] = []

    def fake_fetch(report_type: ReportType, **_kw: Any) -> list[ReportListing]:
        if report_type == "company":
            return []
        return [_listing("10", report_type="industry")]

    def fake_download(
        listing: ReportListing, raw_dir: Path | None = None
    ) -> tuple[DownloadedReport | None, str | None]:
        pdf = (raw_dir or tmp_path) / f"{listing.doc_id}.pdf"
        pdf.write_bytes(b"%PDF-1.4\n")
        return DownloadedReport(listing=listing, pdf_path=pdf, size_bytes=9), None

    def fake_upsert(signals: list[ExtractedSignal], **_kw: Any) -> UpsertSummary:
        upserted_docs.extend(s.listing.doc_id for s in signals)
        return UpsertSummary(signals_upserted=len(signals))

    monkeypatch.setattr(kr_research, "fetch_naver_listings", fake_fetch)
    monkeypatch.setattr(kr_research, "get_existing_doc_ids", lambda _db, _ids: set())
    monkeypatch.setattr(kr_research, "download_report_pdf", fake_download)
    monkeypatch.setattr(
        kr_research,
        "extract_report_signal",
        lambda downloaded, **_kw: (_make_signal(downloaded), None),
    )
    monkeypatch.setattr(kr_research, "upsert_signals", fake_upsert)

    with pytest.raises(SystemicIngestionError) as exc_info:
        kr_research._run_kr_research_pipeline(
            report_types=["company", "industry"],
            pages=1,
            max_pdfs=5,
            database_url="postgresql://unused",
        )

    assert upserted_docs == ["kr_industry_10"]
    assert exc_info.value.summary.signals_upserted == 1
    assert any("0 listings for company" in r for r in exc_info.value.reasons)
