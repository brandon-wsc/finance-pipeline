from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import openai
import pymupdf
import pytest

from finance_pipeline.config import Settings
from finance_pipeline.errors import LLMSystemicError, LLMTransientError
from finance_pipeline.models import (
    DownloadedReport,
    ExtractedReportPayload,
    RawChunk,
    ReportListing,
    USLinkCandidate,
)
from finance_pipeline.tasks.embeddings import call_openai_with_retry, embed_texts
from finance_pipeline.tasks.pdf_extractor import (
    _sanitize_llm_links,
    call_llm_extractor,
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


def _mock_httpx_request(url: str = "https://openrouter.ai/api/v1/chat/completions") -> Any:
    return httpx.Request("POST", url)


def _mock_httpx_response(status_code: int) -> Any:
    return httpx.Response(status_code=status_code, request=_mock_httpx_request())


def test_call_openai_with_retry_classifies_systemic_vs_transient(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slept: list[float] = []
    monkeypatch.setattr("finance_pipeline.tasks.embeddings.time.sleep", slept.append)

    calls = {"n": 0}

    def raise_401() -> None:
        calls["n"] += 1
        raise openai.AuthenticationError(
            "invalid api key",
            response=_mock_httpx_response(401),
            body=None,
        )

    with pytest.raises(LLMSystemicError):
        call_openai_with_retry(raise_401, operation="test", max_retries=3)
    assert calls["n"] == 1
    assert slept == []

    calls["n"] = 0

    def raise_402() -> None:
        calls["n"] += 1
        raise openai.APIStatusError(
            "payment required",
            response=_mock_httpx_response(402),
            body=None,
        )

    with pytest.raises(LLMSystemicError):
        call_openai_with_retry(raise_402, operation="test", max_retries=3)
    assert calls["n"] == 1
    assert slept == []

    calls["n"] = 0

    def raise_429() -> None:
        calls["n"] += 1
        raise openai.RateLimitError(
            "rate limited",
            response=_mock_httpx_response(429),
            body=None,
        )

    with pytest.raises(LLMTransientError):
        call_openai_with_retry(raise_429, operation="test", max_retries=3, base_delay_seconds=0.1)
    assert calls["n"] == 3
    assert len(slept) == 2

    slept.clear()
    calls["n"] = 0

    def raise_timeout() -> None:
        calls["n"] += 1
        raise openai.APITimeoutError(
            request=_mock_httpx_request("https://openrouter.ai/api/v1/embeddings")
        )

    with pytest.raises(LLMTransientError):
        call_openai_with_retry(raise_timeout, operation="embed", max_retries=2, base_delay_seconds=0.1)
    assert calls["n"] == 2
    assert len(slept) == 1


def test_missing_api_key_raises_llm_systemic_error() -> None:
    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        LLM_API_KEY=None,
        OPENAI_API_KEY=None,
        EMBEDDING_API_KEY=None,
    )
    with pytest.raises(LLMSystemicError):
        call_llm_extractor(_sample_listing(), "sample text", settings)
    with pytest.raises(LLMSystemicError):
        embed_texts(["hello"], settings)


def test_extract_report_signal_quarantines_invalid_llm_output_and_propagates_api_errors(
    tmp_path: Path,
) -> None:
    content = (
        "SK Hynix HBM3E shipments to Nvidia rose strongly in 4Q26 with strong gross margins "
        "and expanded wafer capacity across advanced packaging lines."
    )
    q_dir = tmp_path / "quarantine"

    pdf_bad_json = _make_pdf(tmp_path / "bad_json.pdf", [content])
    downloaded_bad_json = DownloadedReport(
        listing=_sample_listing("kr_company_bad_json"),
        pdf_path=pdf_bad_json,
        size_bytes=pdf_bad_json.stat().st_size,
    )

    def bad_json_extractor(
        _listing: ReportListing, _text: str, _settings: Settings
    ) -> ExtractedReportPayload:
        json.loads("{not-valid")
        raise AssertionError("unreachable")

    signal, reason = extract_report_signal.fn(
        downloaded=downloaded_bad_json,
        quarantine_dir=q_dir,
        extractor_fn=bad_json_extractor,
    )
    assert signal is None
    assert reason is not None
    assert reason.startswith("llm_invalid_output:")
    assert (q_dir / "bad_json.pdf").exists()

    pdf_validation = _make_pdf(tmp_path / "bad_schema.pdf", [content])
    downloaded_val = DownloadedReport(
        listing=_sample_listing("kr_company_bad_schema"),
        pdf_path=pdf_validation,
        size_bytes=pdf_validation.stat().st_size,
    )

    def bad_schema_extractor(
        _listing: ReportListing, _text: str, _settings: Settings
    ) -> ExtractedReportPayload:
        return ExtractedReportPayload.model_validate({"broker": "TestBroker"})

    signal, reason = extract_report_signal.fn(
        downloaded=downloaded_val,
        extractor_fn=bad_schema_extractor,
    )
    assert signal is None
    assert reason is not None
    assert reason.startswith("llm_invalid_output:")

    def systemic_extractor(
        _listing: ReportListing, _text: str, _settings: Settings
    ) -> ExtractedReportPayload:
        raise LLMSystemicError("401 unauthorized")

    with pytest.raises(LLMSystemicError):
        extract_report_signal.fn(
            downloaded=downloaded_val,
            extractor_fn=systemic_extractor,
        )

    def transient_extractor(
        _listing: ReportListing, _text: str, _settings: Settings
    ) -> ExtractedReportPayload:
        raise LLMTransientError("429 exhausted")

    with pytest.raises(LLMTransientError):
        extract_report_signal.fn(
            downloaded=downloaded_val,
            extractor_fn=transient_extractor,
        )
