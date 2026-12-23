from __future__ import annotations

from datetime import UTC, datetime

from finance_pipeline.models import (
    AdrMapRow,
    ExtractedReportPayload,
    ExtractedSignal,
    ReportListing,
    USLinkCandidate,
)
from finance_pipeline.tasks.upsert_signals import _build_signal_payload, merge_us_links


def test_merge_us_links_prioritizes_adr_and_deduplicates() -> None:
    adr = AdrMapRow(
        krx_code="105560",
        kr_name="KB금융",
        us_ticker="kb",
        exchange="NYSE",
        adr_ratio="1:1",
    )
    llm_links = [
        USLinkCandidate(
            us_ticker="kb",
            mapping_type="explicit",
            confidence=0.85,
            impact_direction="positive",
            relationship="Mentioned ADR",
            evidence_quote="KB Financial ADR outperforms peers.",
        ),
        USLinkCandidate(
            us_ticker="nvda",
            mapping_type="supply_chain_prior",
            confidence=0.8,
            impact_direction="positive",
            relationship="AI GPU demand",
            evidence_quote="HBM shipments to Nvidia rose.",
        ),
        USLinkCandidate(
            us_ticker="NVDA",
            mapping_type="sector_readthrough",
            confidence=0.6,
            impact_direction="neutral",
            relationship="Lower confidence duplicate",
            evidence_quote="Duplicate.",
        ),
        USLinkCandidate(
            us_ticker="INVALID TICKER!",
            mapping_type="explicit",
            confidence=0.5,
            impact_direction="neutral",
            relationship="Should be dropped",
            evidence_quote="",
        ),
    ]

    merged = merge_us_links(adr_match=adr, llm_links=llm_links, rating="Buy")
    by_ticker = {link.us_ticker: link for link in merged}

    assert set(by_ticker.keys()) == {"KB", "NVDA"}
    assert by_ticker["KB"].mapping_type == "adr_1to1"
    assert by_ticker["KB"].confidence == 1.0
    assert by_ticker["KB"].impact_direction == "positive"
    assert by_ticker["KB"].evidence_quote == "KB Financial ADR outperforms peers."
    assert by_ticker["NVDA"].confidence == 0.8
    assert by_ticker["NVDA"].mapping_type == "supply_chain_prior"


def test_signal_payload_excludes_impact_direction() -> None:
    signal = ExtractedSignal(
        listing=ReportListing(
            report_type="company",
            nid="123",
            doc_id="kr_company_123",
            krx_code="000660",
            subject_name="SK하이닉스",
            title="HBM3E Update",
            broker="Mirae",
            published_date="2026-12-23",
            published_at=datetime(2026, 12, 23, tzinfo=UTC),
            detail_url="https://finance.naver.com/research/company_read.naver?nid=123",
            pdf_url="https://stock.pstatic.net/123.pdf",
        ),
        extracted=ExtractedReportPayload(
            broker="Mirae",
            rating="Buy",
            target_price_krw=280000,
            as_of_period="2026Q4",
            key_catalysts=["HBM3E ramp"],
            risks=["FX volatility"],
            tags=["HBM", "AI"],
            english_summary="Strong HBM3E demand.",
            us_links=[],
        ),
        page_count_extracted=3,
    )
    payload = _build_signal_payload(signal)
    assert "impact_direction" not in payload
    assert payload["rating"] == "Buy"
    assert payload["target_price_krw"] == 280000
