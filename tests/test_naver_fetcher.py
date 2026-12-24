from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path

import httpx
import pytest

from finance_pipeline.errors import NaverRateLimitError, NaverTransientError
from finance_pipeline.models import ReportListing
from finance_pipeline.tasks.naver_fetcher import (
    NaverRateLimitError as ReExportedNaverRateLimitError,
)
from finance_pipeline.tasks.naver_fetcher import (
    _fetch_page_listings,
    build_doc_id,
    download_report_pdf,
    get_with_backoff,
    normalize_naver_date,
    parse_naver_api_items,
    parse_naver_list_html,
    parse_retry_after,
    shared_http_client,
)

SAMPLE_COMPANY_HTML = """
<html><body>
<table class="type_1">
  <tr>
    <td><a href="/item/main.naver?code=000660">SK하이닉스</a></td>
    <td><a href="company_read.naver?nid=79123&page=1">HBM3E 수요 급증 지속</a></td>
    <td>미래에셋증권</td>
    <td class="file"><a href="https://stock.pstatic.net/stock-research/company/18/20261223_company_79123.pdf">PDF</a></td>
    <td class="date">26.12.23</td>
    <td>1234</td>
  </tr>
</table>
</body></html>
"""

SAMPLE_INDUSTRY_HTML = """
<html><body>
<table class="type_1">
  <tr>
    <td>반도체</td>
    <td><a href="industry_read.naver?nid=41002&page=1">AI 서버 CapEx 전망 상향</a></td>
    <td>삼성증권</td>
    <td class="file"><a href="https://stock.pstatic.net/stock-research/industry/18/20261222_industry_41002.pdf">PDF</a></td>
    <td class="date">26.12.22</td>
    <td>880</td>
  </tr>
</table>
</body></html>
"""


def test_build_doc_id() -> None:
    assert build_doc_id("company", "79123") == "kr_company_79123"
    assert build_doc_id("industry", " 41002 ") == "kr_industry_41002"


def test_normalize_naver_date() -> None:
    date_str, dt = normalize_naver_date("26.12.23")
    assert date_str == "2026-12-23"
    assert dt.year == 2026 and dt.month == 12 and dt.day == 23
    assert dt.tzinfo == timezone(timedelta(hours=9))

    with pytest.raises(ValueError):
        normalize_naver_date("invalid-date")


def test_parse_company_html_cp949_roundtrip() -> None:
    encoded = SAMPLE_COMPANY_HTML.encode("cp949")
    decoded = encoded.decode("cp949")
    listings = parse_naver_list_html(decoded, report_type="company")
    assert len(listings) == 1
    item = listings[0]
    assert item.doc_id == "kr_company_79123"
    assert item.nid == "79123"
    assert item.krx_code == "000660"
    assert item.subject_name == "SK하이닉스"
    assert item.broker == "미래에셋증권"
    assert item.published_date == "2026-12-23"
    assert item.pdf_url is not None
    assert item.pdf_url.endswith(".pdf")


def test_parse_industry_html() -> None:
    listings = parse_naver_list_html(SAMPLE_INDUSTRY_HTML, report_type="industry")
    assert len(listings) == 1
    item = listings[0]
    assert item.doc_id == "kr_industry_41002"
    assert item.krx_code is None
    assert item.subject_name == "반도체"
    assert item.published_date == "2026-12-22"


def test_parse_naver_api_items() -> None:
    items = [
        {
            "nid": "98897",
            "title": "수확의 해",
            "brokerName": "대신증권",
            "writeDate": "2026-12-23",
            "itemCode": "047050",
            "itemName": "포스코인터내셔널",
        }
    ]
    listings = parse_naver_api_items(items, report_type="company")
    assert len(listings) == 1
    assert listings[0].doc_id == "kr_company_98897"
    assert listings[0].krx_code == "047050"
    assert listings[0].published_date == "2026-12-23"
    assert listings[0].pdf_url is None


def test_parse_retry_after() -> None:
    assert ReExportedNaverRateLimitError is NaverRateLimitError
    assert parse_retry_after("15") == 15.0
    assert parse_retry_after("999") == 120.0
    assert parse_retry_after("-5") is None
    assert parse_retry_after("not-a-number") is None
    assert parse_retry_after(None) is None

    future_30s = format_datetime(datetime.now(UTC) + timedelta(seconds=30), usegmt=True)
    parsed_30s = parse_retry_after(future_30s)
    assert parsed_30s is not None
    assert 25.0 <= parsed_30s <= 31.0

    future_500s = format_datetime(datetime.now(UTC) + timedelta(seconds=500), usegmt=True)
    assert parse_retry_after(future_500s) == 120.0

    past = format_datetime(datetime.now(UTC) - timedelta(seconds=30), usegmt=True)
    assert parse_retry_after(past) is None


def test_get_with_backoff_respects_retry_after_and_raises_rate_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slept: list[float] = []
    monkeypatch.setattr("finance_pipeline.tasks.naver_fetcher.time.sleep", slept.append)

    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            return httpx.Response(429, headers={"Retry-After": "7"}, request=request)
        return httpx.Response(200, text="ok", request=request)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        resp = get_with_backoff(client, "https://stock.naver.com/test", max_attempts=3)
        assert resp.status_code == 200
        assert slept == [7.0]

    slept.clear()

    def always_403(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, request=request)

    with (
        httpx.Client(transport=httpx.MockTransport(always_403)) as client,
        pytest.raises(NaverRateLimitError) as exc_info,
    ):
        get_with_backoff(
            client,
            "https://stock.naver.com/blocked",
            max_attempts=2,
            base_backoff_seconds=1.0,
        )
    assert exc_info.value.status_code == 403
    assert len(slept) == 1


def test_fetch_page_listings_prefers_v2_api_without_legacy_probe() -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(
            200,
            json={
                "items": [
                    {
                        "nid": "99001",
                        "title": "HBM Update",
                        "brokerName": "NH",
                        "writeDate": "2026-12-24",
                        "itemCode": "000660",
                        "itemName": "SK하이닉스",
                    }
                ]
            },
            request=request,
        )

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        listings = _fetch_page_listings(client, "company", page=1)

    assert len(listings) == 1
    assert listings[0].doc_id == "kr_company_99001"
    assert len(seen_urls) == 1
    assert "api/stockSecurity/researches/v2/company" in seen_urls[0]


def test_get_with_backoff_retries_502_504_and_timeouts_into_transient_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    slept: list[float] = []
    monkeypatch.setattr("finance_pipeline.tasks.naver_fetcher.time.sleep", slept.append)

    def always_502(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, request=request)

    with (
        httpx.Client(transport=httpx.MockTransport(always_502)) as client,
        pytest.raises(NaverTransientError, match="HTTP 502"),
    ):
        get_with_backoff(
            client,
            "https://stock.naver.com/502",
            max_attempts=2,
            base_backoff_seconds=1.0,
        )
    assert len(slept) == 1

    slept.clear()

    def always_timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out", request=request)

    with (
        httpx.Client(transport=httpx.MockTransport(always_timeout)) as client,
        pytest.raises(NaverTransientError, match="ReadTimeout"),
    ):
        get_with_backoff(
            client,
            "https://stock.naver.com/timeout",
            max_attempts=2,
            base_backoff_seconds=1.0,
        )
    assert len(slept) == 1

    slept.clear()

    def always_404(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, request=request)

    with (
        httpx.Client(transport=httpx.MockTransport(always_404)) as client,
        pytest.raises(httpx.HTTPStatusError),
    ):
        get_with_backoff(client, "https://stock.naver.com/missing", max_attempts=3)
    assert slept == []


def test_fetch_page_listings_logs_warning_on_fallback_to_legacy_html(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if "api/stockSecurity" in str(request.url):
            return httpx.Response(200, text="not-json", request=request)
        return httpx.Response(
            200,
            content=SAMPLE_COMPANY_HTML.encode("cp949"),
            request=request,
        )

    with (
        caplog.at_level(logging.WARNING),
        httpx.Client(transport=httpx.MockTransport(handler)) as client,
    ):
        listings = _fetch_page_listings(client, "company", page=1)

    assert len(listings) == 1
    assert listings[0].doc_id == "kr_company_79123"
    assert any("falling back to legacy HTML" in rec.message for rec in caplog.records)


def _sample_listing(pdf_url: str | None = None) -> ReportListing:
    return ReportListing(
        report_type="company",
        nid="79123",
        doc_id="kr_company_79123",
        krx_code="000660",
        subject_name="SK하이닉스",
        title="HBM Update",
        broker="Mirae",
        published_date="2026-12-24",
        published_at=datetime(2026, 12, 24, tzinfo=UTC),
        detail_url="https://stock.naver.com/research/company/79123",
        pdf_url=pdf_url,
    )


def test_download_report_pdf_quarantines_permanent_defects_and_raises_transient(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr("finance_pipeline.tasks.naver_fetcher.time.sleep", lambda _s: None)

    def make_client(handler) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(handler))

    # invalid detail JSON
    def invalid_json(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="{broken", request=request)

    monkeypatch.setattr(
        "finance_pipeline.tasks.naver_fetcher._SHARED_HTTP_CLIENT",
        type("_FakeVar", (), {"get": staticmethod(lambda: make_client(invalid_json))})(),
    )
    downloaded, reason = download_report_pdf.fn(
        listing=_sample_listing(pdf_url=None),
        raw_dir=tmp_path,
        delay_seconds=0.0,
    )
    assert downloaded is None
    assert reason == "invalid_detail_json"

    # missing pdf url
    def missing_url(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"attachUrl": ""}, request=request)

    monkeypatch.setattr(
        "finance_pipeline.tasks.naver_fetcher._SHARED_HTTP_CLIENT",
        type("_FakeVar", (), {"get": staticmethod(lambda: make_client(missing_url))})(),
    )
    downloaded, reason = download_report_pdf.fn(
        listing=_sample_listing(pdf_url=None),
        raw_dir=tmp_path,
        delay_seconds=0.0,
    )
    assert downloaded is None
    assert reason == "missing_pdf_url"

    # invalid magic bytes
    def html_instead_of_pdf(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"<html>error</html>", request=request)

    monkeypatch.setattr(
        "finance_pipeline.tasks.naver_fetcher._SHARED_HTTP_CLIENT",
        type("_FakeVar", (), {"get": staticmethod(lambda: make_client(html_instead_of_pdf))})(),
    )
    downloaded, reason = download_report_pdf.fn(
        listing=_sample_listing(pdf_url="https://stock.pstatic.net/bad.pdf"),
        raw_dir=tmp_path,
        delay_seconds=0.0,
    )
    assert downloaded is None
    assert reason == "invalid_pdf_magic"

    # transient 504 raises NaverTransientError instead of returning quarantine reason
    def always_504(request: httpx.Request) -> httpx.Response:
        return httpx.Response(504, request=request)

    monkeypatch.setattr(
        "finance_pipeline.tasks.naver_fetcher._SHARED_HTTP_CLIENT",
        type("_FakeVar", (), {"get": staticmethod(lambda: make_client(always_504))})(),
    )
    with pytest.raises(NaverTransientError):
        download_report_pdf.fn(
            listing=_sample_listing(pdf_url="https://stock.pstatic.net/504.pdf"),
            raw_dir=tmp_path,
            delay_seconds=0.0,
        )


def test_shared_http_client_context_sets_and_resets() -> None:
    from finance_pipeline.tasks import naver_fetcher

    assert naver_fetcher._SHARED_HTTP_CLIENT.get() is None
    with shared_http_client() as client:
        assert naver_fetcher._SHARED_HTTP_CLIENT.get() is client
    assert naver_fetcher._SHARED_HTTP_CLIENT.get() is None
