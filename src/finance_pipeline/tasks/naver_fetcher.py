from __future__ import annotations

import logging
import random
import re
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

import httpx
from bs4 import BeautifulSoup
from prefect import get_run_logger, task
from prefect.exceptions import MissingContextError

from finance_pipeline.config import get_settings
from finance_pipeline.errors import NaverRateLimitError, NaverTransientError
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
RATE_LIMIT_STATUS_CODES = frozenset({403, 429})
RETRYABLE_STATUS_CODES = frozenset({403, 429, 502, 503, 504})
MAX_RETRY_AFTER_SECONDS = 120.0
DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Referer": f"{NAVER_BASE_URL}/",
}

_SHARED_HTTP_CLIENT: ContextVar[httpx.Client | None] = ContextVar(
    "_SHARED_HTTP_CLIENT",
    default=None,
)


@contextmanager
def shared_http_client(timeout: float = 30.0) -> Iterator[httpx.Client]:
    """Share one keep-alive httpx.Client across tasks inside a flow run."""
    with httpx.Client(
        headers=DEFAULT_HEADERS,
        timeout=timeout,
        follow_redirects=True,
    ) as client:
        token = _SHARED_HTTP_CLIENT.set(client)
        try:
            yield client
        finally:
            _SHARED_HTTP_CLIENT.reset(token)


@contextmanager
def _acquire_http_client(timeout: float) -> Iterator[httpx.Client]:
    shared = _SHARED_HTTP_CLIENT.get()
    if shared is not None:
        yield shared
        return
    with httpx.Client(
        headers=DEFAULT_HEADERS,
        timeout=timeout,
        follow_redirects=True,
    ) as client:
        yield client


def _get_logger() -> logging.Logger | logging.LoggerAdapter[logging.Logger]:
    try:
        return get_run_logger()
    except MissingContextError:
        return logging.getLogger(__name__)


def polite_sleep(delay_seconds: float) -> float:
    """Sleep for `delay_seconds` with +/- jitter to avoid robotic fixed-interval bursts."""
    if delay_seconds <= 0:
        return 0.0
    actual = delay_seconds * random.uniform(0.75, 1.5)
    time.sleep(actual)
    return actual


def parse_retry_after(header_value: str | None) -> float | None:
    """Parse numeric seconds or RFC 9110 HTTP-date Retry-After header, capped to avoid runaway waits."""
    if not header_value:
        return None
    raw = header_value.strip()
    try:
        seconds = float(raw)
    except ValueError:
        try:
            retry_dt = parsedate_to_datetime(raw)
        except (TypeError, ValueError):
            return None
        if retry_dt.tzinfo is None:
            retry_dt = retry_dt.replace(tzinfo=UTC)
        seconds = (retry_dt - datetime.now(UTC)).total_seconds()
    if seconds < 0:
        return None
    return min(seconds, MAX_RETRY_AFTER_SECONDS)


def get_with_backoff(
    client: httpx.Client,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    max_attempts: int = 3,
    base_backoff_seconds: float = 5.0,
) -> httpx.Response:
    """GET with Retry-After and exponential backoff on 403/429/502/503/504 and transport errors."""
    logger = _get_logger()
    last_response: httpx.Response | None = None
    last_exc: Exception | None = None

    for attempt in range(max_attempts):
        try:
            response = client.get(url, params=params, headers=headers)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_exc = exc
            last_response = None
            if attempt + 1 < max_attempts:
                wait_seconds = base_backoff_seconds * (3**attempt) * random.uniform(0.85, 1.25)
                logger.warning(
                    "%s from %s (attempt %d/%d); backing off %.1fs",
                    type(exc).__name__,
                    url,
                    attempt + 1,
                    max_attempts,
                    wait_seconds,
                )
                time.sleep(wait_seconds)
            continue

        if response.status_code not in RETRYABLE_STATUS_CODES:
            response.raise_for_status()
            return response

        last_response = response
        last_exc = None
        if attempt + 1 < max_attempts:
            retry_after = parse_retry_after(response.headers.get("Retry-After"))
            wait_seconds = (
                retry_after
                if retry_after is not None
                else base_backoff_seconds * (3**attempt) * random.uniform(0.85, 1.25)
            )
            logger.warning(
                "HTTP %d from %s (attempt %d/%d); backing off %.1fs",
                response.status_code,
                url,
                attempt + 1,
                max_attempts,
                wait_seconds,
            )
            time.sleep(wait_seconds)

    if last_response is not None:
        if last_response.status_code in RATE_LIMIT_STATUS_CODES:
            raise NaverRateLimitError(last_response.status_code, str(last_response.url))
        raise NaverTransientError(
            str(last_response.url),
            f"HTTP {last_response.status_code}",
        )

    assert last_exc is not None
    raise NaverTransientError(url, f"{type(last_exc).__name__}: {last_exc}") from last_exc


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


def _resolve_pdf_url(
    client: httpx.Client,
    listing: ReportListing,
) -> tuple[str | None, bool, str | None]:
    """Return `(pdf_url, did_fetch_detail_api, quarantine_reason)`."""
    if listing.pdf_url:
        return listing.pdf_url, False, None
    detail_api = f"{NAVER_API_RESEARCH_URLS[listing.report_type]}/{listing.nid}"
    response = get_with_backoff(
        client,
        detail_api,
        headers={**DEFAULT_HEADERS, "Referer": f"{NAVER_STOCK_BASE_URL}/"},
    )
    try:
        data = response.json()
    except ValueError:
        return None, True, "invalid_detail_json"
    if not isinstance(data, dict):
        return None, True, "invalid_detail_json"
    attach_url = str(data.get("attachUrl") or "").strip()
    if not attach_url:
        return None, True, "missing_pdf_url"
    return attach_url, True, None


def _fetch_page_listings(
    client: httpx.Client,
    report_type: ReportType,
    page: int,
) -> list[ReportListing]:
    """Query stock.naver.com v2 JSON API first (avoids 302 probes), falling back to legacy HTML."""
    logger = _get_logger()
    api_url = NAVER_API_RESEARCH_URLS[report_type]
    try:
        api_resp = get_with_backoff(
            client,
            api_url,
            params={"page": page, "size": 20},
            headers={**DEFAULT_HEADERS, "Referer": f"{NAVER_STOCK_BASE_URL}/"},
        )
        payload = api_resp.json()
        items = payload.get("items") if isinstance(payload, dict) else []
        if isinstance(items, list):
            parsed = parse_naver_api_items(items, report_type=report_type)
            if parsed:
                return parsed
        logger.warning(
            "Naver v2 API returned no listings for %s page %d; falling back to legacy HTML",
            report_type,
            page,
        )
    except NaverRateLimitError:
        raise
    except Exception as exc:
        logger.warning(
            "Naver v2 API failed for %s page %d (%s); falling back to legacy HTML",
            report_type,
            page,
            exc,
        )

    legacy_url = NAVER_RESEARCH_URLS[report_type]
    response = get_with_backoff(client, legacy_url, params={"page": page})
    html = response.content.decode("cp949", errors="replace")
    return parse_naver_list_html(html, report_type=report_type)


@task(name="fetch-naver-listings")
def fetch_naver_listings(
    report_type: ReportType,
    pages: int = 1,
    delay_seconds: float | None = None,
) -> list[ReportListing]:
    settings = get_settings()
    delay = settings.naver_request_delay_seconds if delay_seconds is None else delay_seconds
    results: list[ReportListing] = []
    seen_doc_ids: set[str] = set()

    with _acquire_http_client(timeout=20.0) as client:
        for page in range(1, pages + 1):
            page_listings = _fetch_page_listings(client, report_type, page)
            for item in page_listings:
                if item.doc_id not in seen_doc_ids:
                    seen_doc_ids.add(item.doc_id)
                    results.append(item)
            if page < pages:
                polite_sleep(delay)

    return results


@task(name="download-report-pdf")
def download_report_pdf(
    listing: ReportListing,
    raw_dir: Path | None = None,
    delay_seconds: float | None = None,
) -> tuple[DownloadedReport | None, str | None]:
    logger = _get_logger()
    settings = get_settings()
    target_dir = raw_dir or settings.raw_pdf_dir or Path("data/raw")
    target_dir.mkdir(parents=True, exist_ok=True)
    delay = settings.naver_request_delay_seconds if delay_seconds is None else delay_seconds

    pdf_path = target_dir / f"{listing.doc_id}.pdf"
    if pdf_path.exists():
        head = pdf_path.read_bytes()[: len(PDF_MAGIC)]
        if head == PDF_MAGIC:
            return (
                DownloadedReport(
                    listing=listing,
                    pdf_path=pdf_path,
                    size_bytes=pdf_path.stat().st_size,
                ),
                None,
            )

    polite_sleep(delay)

    with _acquire_http_client(timeout=30.0) as client:
        pdf_url, fetched_detail, resolve_error = _resolve_pdf_url(client, listing)
        if resolve_error or not pdf_url:
            reason = resolve_error or "missing_pdf_url"
            logger.warning("Quarantining %s: %s", listing.doc_id, reason)
            return None, reason
        if fetched_detail:
            polite_sleep(delay)
        resolved_listing = listing.model_copy(update={"pdf_url": pdf_url})
        response = get_with_backoff(client, pdf_url)
        content = response.content

    if not content.startswith(PDF_MAGIC):
        logger.warning(
            "Quarantining %s: downloaded payload does not start with %%PDF- magic bytes",
            listing.doc_id,
        )
        return None, "invalid_pdf_magic"

    pdf_path.write_bytes(content)
    return (
        DownloadedReport(
            listing=resolved_listing,
            pdf_path=pdf_path,
            size_bytes=len(content),
        ),
        None,
    )
