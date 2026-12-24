from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import pymupdf

from finance_pipeline.config import Settings
from finance_pipeline.models import (
    DownloadedReport,
    ExtractedReportPayload,
    RawChunk,
    ReportListing,
    USLinkCandidate,
)
from finance_pipeline.tasks.pdf_extractor import (
    _sanitize_llm_links,
    extract_pdf_text,
    extract_report_signal,
    format_chunk_context_header,
    quarantine_pdf,
)


def _make_pdf(path: Path, page_texts: list[str]) -> Path:
    doc = pymupdf.open()
    for text in page_texts:
        page = doc.new_page()
        if text:
            page.insert_text((72, 72), text)
    doc.save(path)
    doc.close()
    return path


def _sample_listing(doc_id: str = "kr_company_999") -> ReportListing:
    return ReportListing(
        report_type="company",
        nid="999",
        doc_id=doc_id,
        krx_code="000660",
        subject_name="SK하이닉스",
        title="HBM3E Ramp Update",
        broker="TestBroker",
        published_date="2026-12-23",
        published_at=datetime(2026, 12, 23, tzinfo=UTC),
        detail_url="https://finance.naver.com/research/company_read.naver?nid=999",
        pdf_url="https://stock.pstatic.net/sample.pdf",
    )


def test_extract_pdf_text_reads_all_pages_by_default_and_respects_max_pages(tmp_path: Path) -> None:
    pdf_path = _make_pdf(
        tmp_path / "sample.pdf",
        [
            "Page one semiconductor report content with NVDA HBM3E supply.",
            "Page two revenue guidance and target price analysis.",
            "Page three risk factors and supply chain readthrough.",
            "Page four deep-dive capex forecast and earnings table.",
        ],
    )
    all_text, all_pages = extract_pdf_text(pdf_path, max_pages=0)
    assert all_pages == 4
    assert "Page four" in all_text

    capped_text, capped_pages = extract_pdf_text(pdf_path, max_pages=3)
    assert capped_pages == 3
    assert "Page three" in capped_text
    assert "Page four" not in capped_text


def test_quarantine_pdf_moves_file_and_writes_reason(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    quarantine_dir = tmp_path / "quarantine"
    pdf_path = _make_pdf(raw_dir / "kr_company_999.pdf", [""])

    dest = quarantine_pdf(pdf_path, quarantine_dir, "empty_or_scanned_pdf")
    assert not pdf_path.exists()
    assert dest.exists()
    reason_file = quarantine_dir / "kr_company_999.reason.txt"
    assert "empty_or_scanned_pdf" in reason_file.read_text(encoding="utf-8")


def test_sanitize_llm_links_forbids_llm_emitted_adr_1to1() -> None:
    links = [
        USLinkCandidate(
            us_ticker="NVDA",
            mapping_type="adr_1to1",
            confidence=0.9,
            impact_direction="positive",
        )
    ]
    sanitized = _sanitize_llm_links(links)
    assert sanitized[0].mapping_type == "explicit"


def test_extract_report_signal_builds_derived_english_chunks_with_embeddings(
    tmp_path: Path,
) -> None:
    pdf_path = _make_pdf(
        tmp_path / "full.pdf",
        [
            "Page 1: SK Hynix HBM3E shipments to Nvidia rose strongly in 4Q26 with high margins.",
            "Page 2: Capital expenditure for HBM4 packaging expands across Korean equipment peers.",
        ],
    )
    listing = _sample_listing("kr_company_1001")
    downloaded = DownloadedReport(
        listing=listing,
        pdf_path=pdf_path,
        size_bytes=pdf_path.stat().st_size,
    )

    def fake_extractor(
        _listing: ReportListing, _text: str, _settings: Settings
    ) -> ExtractedReportPayload:
        return ExtractedReportPayload(
            broker="TestBroker",
            rating="Buy",
            target_price_krw=280000,
            as_of_period="2026Q4",
            key_catalysts=["HBM3E demand"],
            risks=["Supply bottleneck"],
            tags=["HBM"],
            english_summary="SK Hynix HBM3E shipments to Nvidia accelerated.",
            us_links=[
                USLinkCandidate(
                    us_ticker="NVDA",
                    mapping_type="supply_chain_prior",
                    confidence=0.9,
                    impact_direction="positive",
                    relationship="HBM3E supplier to Nvidia",
                    evidence_quote="HBM3E shipments to Nvidia rose strongly.",
                )
            ],
        )

    def fake_distiller(
        lst: ReportListing,
        ext: ExtractedReportPayload,
        raw_chunks: Sequence[RawChunk],
        _settings: Settings,
    ) -> list[tuple[RawChunk, str]]:
        return [
            (
                chunk,
                f"{format_chunk_context_header(lst, ext, chunk.page_number)}\nDerived English chunk {idx}.",
            )
            for idx, chunk in enumerate(raw_chunks)
        ]

    def fake_embed(texts: Sequence[str], _settings: Settings) -> list[list[float]]:
        return [[0.01] * 1536 for _ in texts]

    signal, reason = extract_report_signal.fn(
        downloaded=downloaded,
        extractor_fn=fake_extractor,
        chunk_distiller_fn=fake_distiller,
        embed_fn=fake_embed,
    )
    assert reason is None
    assert signal is not None
    assert signal.total_pages == 2
    assert signal.page_count_extracted == 2
    assert len(signal.chunks) >= 1
    assert "Linked US: NVDA" in signal.chunks[0].content
    assert len(signal.chunks[0].embedding) == 1536
