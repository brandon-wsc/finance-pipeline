from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pymupdf

from finance_pipeline.models import DownloadedReport, ReportListing
from finance_pipeline.tasks.pdf_extractor import extract_pdf_text, quarantine_pdf


def _make_pdf(path: Path, page_texts: list[str]) -> Path:
    doc = pymupdf.open()
    for text in page_texts:
        page = doc.new_page()
        if text:
            page.insert_text((72, 72), text)
    doc.save(path)
    doc.close()
    return path


def test_extract_pdf_text_truncates_to_max_pages(tmp_path: Path) -> None:
    pdf_path = _make_pdf(
        tmp_path / "sample.pdf",
        [
            "Page one semiconductor report content with NVDA HBM3E supply.",
            "Page two revenue guidance and target price analysis.",
            "Page three risk factors and supply chain readthrough.",
            "Page four appendix should be truncated.",
        ],
    )
    text, pages_read = extract_pdf_text(pdf_path, max_pages=3)
    assert pages_read == 3
    assert "Page one" in text
    assert "Page three" in text
    assert "Page four" not in text


def test_quarantine_pdf_moves_file_and_writes_reason(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"
    pdf_path = _make_pdf(raw_dir / "kr_company_999.pdf", [""])

    listing = ReportListing(
        report_type="company",
        nid="999",
        doc_id="kr_company_999",
        krx_code="005930",
        subject_name="삼성전자",
        title="Scanned Report",
        broker="TestBroker",
        published_date="2026-12-23",
        published_at=datetime(2026, 12, 23, tzinfo=UTC),
        detail_url="https://finance.naver.com/research/company_read.naver?nid=999",
        pdf_url="https://stock.pstatic.net/sample.pdf",
    )
    _ = DownloadedReport(listing=listing, pdf_path=pdf_path, size_bytes=pdf_path.stat().st_size)

    dest = quarantine_pdf(pdf_path, quarantine_dir, "empty_or_scanned_pdf")
    assert not pdf_path.exists()
    assert dest.exists()
    reason_file = quarantine_dir / "kr_company_999.reason.txt"
    assert "empty_or_scanned_pdf" in reason_file.read_text(encoding="utf-8")
