from __future__ import annotations

from datetime import timedelta, timezone

import pytest

from finance_pipeline.tasks.naver_fetcher import (
    build_doc_id,
    normalize_naver_date,
    parse_naver_api_items,
    parse_naver_list_html,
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
