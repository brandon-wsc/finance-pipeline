from __future__ import annotations

import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

import httpx
from bs4 import BeautifulSoup
from prefect import get_run_logger, task

from finance_pipeline.config import get_settings
from finance_pipeline.models import DownloadedReport, ReportListing, ReportType

NAVER_BASE_URL = "https://finance.naver.com"
NAVER_STOCK_BASE_URL = "https://stock.naver.com"
NAVER_RESEARCH_URLS: dict[ReportType, str] = {
    "company": f"{NAVER_BASE_URL}/research/company_list.naver",
    "industry": f"{NAVER_BASE_URL}/research/industry_list.naver",
}
NAVER_API_RESEARCH_URLS: dict[ReportType, str] = {
    "company": f"{NAVER_STOCK_BASE_URL}/api/stockSecurity/researches/v2/company",
    "industry": f"{NAVER_STOCK_BASE_URL}/api/stockSecurity/researches/v2/industry",
}
KST = timezone(timedelta(hours=9))
PDF_MAGIC = b"%PDF-"
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": f"{NAVER_BASE_URL}/",
}


def build_doc_id(report_type: ReportType, nid: str) -> str:
    return f"kr_{report_type}_{nid.strip()}"


def normalize_naver_date(raw_date: str) -> tuple[str, datetime]:
    cleaned = raw_date.strip()
    match = re.fullmatch(r"(\d{2})\.(\d{2})\.(\d{2})", cleaned)
    if match:
        year = 2000 + int(match.group(1))
        month = int(match.group(2))
        day = int(match.group(3))
        dt = datetime(year, month, day, 0, 0, 0, tzinfo=KST)
        return dt.strftime("%Y-%m-%d"), dt
    match_full = re.fullmatch(r"(\d{4})[.\-](\d{2})[.\-](\d{2})", cleaned)
    if match_full:
        year = int(match_full.group(1))
        month = int(match_full.group(2))
        day = int(match_full.group(3))
        dt = datetime(year, month, day, 0, 0, 0, tzinfo=KST)
        return dt.strftime("%Y-%m-%d"), dt
    raise ValueError(f"Unrecognized Naver date format: {raw_date!r}")


def _extract_query_param(href: str, param: str) -> str | None:
    parsed = urlparse(href)
    values = parse_qs(parsed.query).get(param)
    return values[0].strip() if values and values[0].strip() else None


def parse_naver_list_html(html: str, report_type: ReportType) -> list[ReportListing]:
    soup = BeautifulSoup(html, "html.parser")
    table = soup.find("table", class_="type_1")
    if table is None:
        return []

    listings: list[ReportListing] = []
    for row in table.find_all("tr"):
        cells = row.find_all("td")
        if len(cells) < 5:
            continue

        subject_cell = cells[0]
        title_cell = cells[1]
        broker_cell = cells[2]
        file_cell = cells[3]
        date_cell = cells[4]

        title_link = title_cell.find("a", href=True)
        pdf_link = file_cell.find("a", href=True)
        if title_link is None or pdf_link is None:
            continue

        title_href = str(title_link["href"])
        nid = _extract_query_param(title_href, "nid")
        if not nid:
            continue

        krx_code: str | None = None
        if report_type == "company":
            subject_link = subject_cell.find("a", href=True)
            if subject_link is not None:
                code = _extract_query_param(str(subject_link["href"]), "code")
                if code and re.fullmatch(r"\d{6}", code):
                    krx_code = code

        raw_date = date_cell.get_text(strip=True)
        try:
            published_date, published_at = normalize_naver_date(raw_date)
        except ValueError:
            continue

        detail_url = urljoin(f"{NAVER_BASE_URL}/research/", title_href)
        pdf_url = urljoin(f"{NAVER_BASE_URL}/research/", str(pdf_link["href"]))

        listings.append(
            ReportListing(
                report_type=report_type,
                nid=nid,
                doc_id=build_doc_id(report_type, nid),
                krx_code=krx_code,
                subject_name=subject_cell.get_text(strip=True),
                title=title_link.get_text(strip=True),
                broker=broker_cell.get_text(strip=True),
                published_date=published_date,
                published_at=published_at,
                detail_url=detail_url,
                pdf_url=pdf_url,
            )
        )

    return listings


def parse_naver_api_items(
    items: list[dict[str, Any]],
    report_type: ReportType,
) -> list[ReportListing]:
    """Parse items from stock.naver.com's /api/stockSecurity/researches/v2/{type} endpoint."""
    listings: list[ReportListing] = []
    for item in items:
        nid = str(item.get("nid") or "").strip()
        if not nid:
            continue

        raw_date = str(item.get("writeDate") or "").strip()
        try:
            published_date, published_at = normalize_naver_date(raw_date)
        except ValueError:
            continue

        krx_code: str | None = None
        if report_type == "company":
            code = str(item.get("itemCode") or "").strip()
            if re.fullmatch(r"\d{6}", code):
                krx_code = code
            subject_name = str(item.get("itemName") or "").strip()
        else:
            subject_name = str(
                item.get("industryKoreanName") or item.get("industry") or ""
            ).strip()

        attach_url = str(item.get("attachUrl") or "").strip() or None
        detail_url = f"{NAVER_STOCK_BASE_URL}/research/{report_type}/{nid}"

        listings.append(
            ReportListing(
                report_type=report_type,
                nid=nid,
                doc_id=build_doc_id(report_type, nid),
                krx_code=krx_code,
                subject_name=subject_name,
                title=str(item.get("title") or "").strip(),
                broker=str(item.get("brokerName") or "").strip(),
                published_date=published_date,
                published_at=published_at,
                detail_url=detail_url,
                pdf_url=attach_url,
            )
        )
    return listings


def _resolve_pdf_url(client: httpx.Client, listing: ReportListing) -> str | None:
    if listing.pdf_url:
        return listing.pdf_url
    detail_api = f"{NAVER_API_RESEARCH_URLS[listing.report_type]}/{listing.nid}"
    response = client.get(
        detail_api,
        headers={**DEFAULT_HEADERS, "Referer": f"{NAVER_STOCK_BASE_URL}/"},
    )
    response.raise_for_status()
    data = response.json()
    attach_url = str(data.get("attachUrl") or "").strip()
    return attach_url or None


@task(name="fetch-naver-listings", retries=3, retry_delay_seconds=5)
def fetch_naver_listings(
    report_type: ReportType,
    pages: int = 1,
    delay_seconds: float | None = None,
) -> list[ReportListing]:
    settings = get_settings()
    delay = settings.naver_request_delay_seconds if delay_seconds is None else delay_seconds
    legacy_url = NAVER_RESEARCH_URLS[report_type]
    api_url = NAVER_API_RESEARCH_URLS[report_type]
    results: list[ReportListing] = []
    seen_doc_ids: set[str] = set()

    with httpx.Client(headers=DEFAULT_HEADERS, timeout=20.0, follow_redirects=True) as client:
        for page in range(1, pages + 1):
            response = client.get(legacy_url, params={"page": page})
            response.raise_for_status()

            page_listings: list[ReportListing] = []
            if "stock.naver.com" not in str(response.url):
                html = response.content.decode("cp949", errors="replace")
                page_listings = parse_naver_list_html(html, report_type=report_type)

            if not page_listings:
                api_resp = client.get(
                    api_url,
                    params={"page": page, "size": 20},
                    headers={**DEFAULT_HEADERS, "Referer": f"{NAVER_STOCK_BASE_URL}/"},
                )
                api_resp.raise_for_status()
                payload = api_resp.json()
                items = payload.get("items") if isinstance(payload, dict) else []
                if isinstance(items, list):
                    page_listings = parse_naver_api_items(items, report_type=report_type)

            for item in page_listings:
                if item.doc_id not in seen_doc_ids:
                    seen_doc_ids.add(item.doc_id)
                    results.append(item)
            if page < pages and delay > 0:
                time.sleep(delay)

    return results


@task(name="download-report-pdf", retries=3, retry_delay_seconds=5)
def download_report_pdf(
    listing: ReportListing,
    raw_dir: Path | None = None,
    delay_seconds: float | None = None,
) -> DownloadedReport | None:
    logger = get_run_logger()
    settings = get_settings()
    target_dir = raw_dir or settings.raw_pdf_dir
    target_dir.mkdir(parents=True, exist_ok=True)
    delay = settings.naver_request_delay_seconds if delay_seconds is None else delay_seconds

    pdf_path = target_dir / f"{listing.doc_id}.pdf"
    if pdf_path.exists():
        head = pdf_path.read_bytes()[: len(PDF_MAGIC)]
        if head == PDF_MAGIC:
            return DownloadedReport(
                listing=listing,
                pdf_path=pdf_path,
                size_bytes=pdf_path.stat().st_size,
            )

    if delay > 0:
        time.sleep(delay)

    with httpx.Client(headers=DEFAULT_HEADERS, timeout=30.0, follow_redirects=True) as client:
        pdf_url = _resolve_pdf_url(client, listing)
        if not pdf_url:
            logger.warning("Skipping %s: no PDF attachment URL found", listing.doc_id)
            return None
        resolved_listing = listing.model_copy(update={"pdf_url": pdf_url})
        response = client.get(pdf_url)
        response.raise_for_status()
        content = response.content

    if not content.startswith(PDF_MAGIC):
        logger.warning(
            "Skipping %s: downloaded payload does not start with %%PDF- magic bytes",
            listing.doc_id,
        )
        return None

    pdf_path.write_bytes(content)
    return DownloadedReport(
        listing=resolved_listing,
        pdf_path=pdf_path,
        size_bytes=len(content),
    )
