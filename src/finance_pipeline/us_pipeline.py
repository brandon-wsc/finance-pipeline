from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from typing import Any

import httpx

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.domain import UsTicker
from finance_pipeline.us_domain import (
    BarUpsertResult,
    UsApiCredentials,
    UsDailyBar,
    UsDataSource,
    UsIngestionSummary,
    UsSourceFetchError,
    UsSystemicIngestionError,
    parse_alpaca_bars_page,
    parse_finnhub_filings,
    parse_finnhub_metrics,
    parse_finnhub_profile_currency,
)
from finance_pipeline.us_store import UsMarketStore

logger = logging.getLogger(__name__)

# Alpaca free (Basic) plans reject SIP queries reaching into the most recent 15 minutes,
# so every bars request ends strictly before that window (1-minute safety margin).
ALPACA_RECENT_DATA_EMBARGO = timedelta(minutes=16)


def alpaca_bars_end(observed_at: datetime) -> str:
    """RFC3339 UTC `end` for Alpaca bars requests, outside the free-plan SIP embargo."""
    end = (observed_at - ALPACA_RECENT_DATA_EMBARGO).astimezone(UTC)
    return end.strftime("%Y-%m-%dT%H:%M:%SZ")


def _is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or 500 <= status_code < 600


class _RetryableFetchError(RuntimeError):
    """Internal signal from a single HTTP attempt that the caller may retry."""


class UsMarketPipeline:
    """Orchestrates Alpaca EOD bars and Finnhub fundamentals/filings for active US tickers.

    Owns the single HTTP retry + Finnhub pacing layer (zero Prefect task retries).
    Flushes healthy writes per source/ticker before raising UsSystemicIngestionError.
    """

    def __init__(
        self,
        settings: Settings,
        store: UsMarketStore,
        credentials: UsApiCredentials,
        *,
        http_client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._settings = settings
        self._store = store
        self._credentials = credentials
        self._http_client = http_client
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._last_finnhub_call: float | None = None

    @classmethod
    def from_settings(
        cls,
        settings: Settings | None = None,
        *,
        http_client: httpx.Client | None = None,
    ) -> UsMarketPipeline:
        resolved = settings or get_settings()
        credentials = UsApiCredentials(
            alpaca_api_key=resolved.alpaca_api_key,
            alpaca_api_secret=resolved.alpaca_api_secret,
            finnhub_api_key=resolved.finnhub_api_key,
        )
        return cls(
            settings=resolved,
            store=UsMarketStore.from_settings(resolved),
            credentials=credentials,
            http_client=http_client,
        )

    def _pace_finnhub(self) -> None:
        interval = self._settings.finnhub_min_interval_seconds
        if interval <= 0:
            return
        now = self._monotonic()
        if self._last_finnhub_call is not None:
            elapsed = now - self._last_finnhub_call
            if elapsed < interval:
                self._sleep(interval - elapsed)
        self._last_finnhub_call = self._monotonic()

    def _attempt_get_json(
        self,
        client: httpx.Client,
        *,
        source: UsDataSource,
        target: str,
        url: str,
        params: Mapping[str, str | int],
        headers: Mapping[str, str],
    ) -> Any:
        try:
            response = client.get(url, params=params, headers=headers)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            raise _RetryableFetchError(f"transport error: {exc}") from exc

        if response.status_code == 200:
            try:
                return response.json()
            except ValueError as exc:
                raise UsSourceFetchError(source, target, f"invalid JSON: {exc}") from exc

        detail = f"HTTP {response.status_code}"
        if _is_retryable_status(response.status_code):
            raise _RetryableFetchError(detail)
        raise UsSourceFetchError(source, target, detail)

    def _get_json(
        self,
        client: httpx.Client,
        *,
        source: UsDataSource,
        target: str,
        url: str,
        params: Mapping[str, str | int],
        headers: Mapping[str, str],
    ) -> Any:
        max_attempts = self._settings.http_max_retries
        last_error = "unknown fetch error"
        for attempt in range(1, max_attempts + 1):
            try:
                return self._attempt_get_json(
                    client,
                    source=source,
                    target=target,
                    url=url,
                    params=params,
                    headers=headers,
                )
            except _RetryableFetchError as exc:
                last_error = str(exc)
                if attempt < max_attempts:
                    self._sleep(self._settings.http_backoff_seconds * (2 ** (attempt - 1)))
                    continue
                raise UsSourceFetchError(source, target, last_error) from exc.__cause__

        raise UsSourceFetchError(source, target, last_error)

    def _fetch_alpaca_bars_bucket(
        self,
        client: httpx.Client,
        tickers: Sequence[UsTicker],
        *,
        start_date: date,
        observed_at: datetime,
    ) -> list[UsDailyBar]:
        if not tickers:
            return []
        base_url = self._settings.alpaca_data_url.rstrip("/")
        url = f"{base_url}/v2/stocks/bars"
        headers = {
            "APCA-API-KEY-ID": self._credentials.alpaca_api_key,
            "APCA-API-SECRET-KEY": self._credentials.alpaca_api_secret,
        }
        symbols_csv = ",".join(str(t) for t in tickers)
        all_bars: list[UsDailyBar] = []
        page_token: str | None = None

        while True:
            params: dict[str, str | int] = {
                "symbols": symbols_csv,
                "timeframe": "1Day",
                "start": start_date.isoformat(),
                "end": alpaca_bars_end(observed_at),
                "feed": self._settings.alpaca_feed,
                "adjustment": self._settings.alpaca_adjustment,
                "limit": 10000,
            }
            if page_token is not None:
                params["page_token"] = page_token

            payload = self._get_json(
                client,
                source=UsDataSource.ALPACA_BARS,
                target=symbols_csv,
                url=url,
                params=params,
                headers=headers,
            )
            if not isinstance(payload, Mapping):
                raise UsSourceFetchError(
                    UsDataSource.ALPACA_BARS, symbols_csv, "unexpected non-object JSON payload"
                )
            page_bars, page_token = parse_alpaca_bars_page(
                payload,
                observed_at=observed_at,
                feed=self._settings.alpaca_feed,
                adjustment=self._settings.alpaca_adjustment,
            )
            all_bars.extend(page_bars)
            if page_token is None:
                break
        return all_bars

    def _ingest_alpaca_bars(
        self,
        client: httpx.Client,
        tickers: Sequence[UsTicker],
        *,
        observed_at: datetime,
        backfill_days: int | None,
    ) -> BarUpsertResult:
        today_utc = observed_at.date()
        default_backfill = backfill_days or self._settings.us_default_backfill_days
        watermarks = self._store.get_latest_bar_dates(tickers)

        if backfill_days is not None:
            backfill_tickers = list(tickers)
            incremental_tickers: list[UsTicker] = []
        else:
            backfill_tickers = [t for t in tickers if t not in watermarks]
            incremental_tickers = [t for t in tickers if t in watermarks]

        bars_to_store: list[UsDailyBar] = []
        if backfill_tickers:
            start = today_utc - timedelta(days=default_backfill)
            bars_to_store.extend(
                self._fetch_alpaca_bars_bucket(
                    client,
                    backfill_tickers,
                    start_date=start,
                    observed_at=observed_at,
                )
            )
        if incremental_tickers:
            earliest_watermark = min(watermarks[t] for t in incremental_tickers)
            start = earliest_watermark - timedelta(days=self._settings.us_incremental_overlap_days)
            bars_to_store.extend(
                self._fetch_alpaca_bars_bucket(
                    client,
                    incremental_tickers,
                    start_date=start,
                    observed_at=observed_at,
                )
            )
        return self._store.upsert_daily_bars(bars_to_store)

    def _fetch_finnhub_reporting_currency(
        self,
        client: httpx.Client,
        ticker: UsTicker,
    ) -> str:
        base_url = self._settings.finnhub_base_url.rstrip("/")
        headers = {"X-Finnhub-Token": self._credentials.finnhub_api_key}
        self._pace_finnhub()
        profile_payload = self._get_json(
            client,
            source=UsDataSource.FINNHUB_PROFILE,
            target=str(ticker),
            url=f"{base_url}/stock/profile2",
            params={"symbol": str(ticker)},
            headers=headers,
        )
        if not isinstance(profile_payload, Mapping):
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_PROFILE, str(ticker), "unexpected non-object JSON payload"
            )
        if profile_payload.get("error"):
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_PROFILE, str(ticker), f"API error: {profile_payload['error']}"
            )
        currency = parse_finnhub_profile_currency(profile_payload)
        if currency is None:
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_PROFILE,
                str(ticker),
                "missing or invalid ISO currency in /stock/profile2 payload",
            )
        return currency

    def _ingest_finnhub_metrics_for_ticker(
        self,
        client: httpx.Client,
        ticker: UsTicker,
        *,
        observed_at: datetime,
    ) -> bool:
        reporting_currency = self._fetch_finnhub_reporting_currency(client, ticker)
        base_url = self._settings.finnhub_base_url.rstrip("/")
        headers = {"X-Finnhub-Token": self._credentials.finnhub_api_key}
        self._pace_finnhub()
        metric_payload = self._get_json(
            client,
            source=UsDataSource.FINNHUB_METRICS,
            target=str(ticker),
            url=f"{base_url}/stock/metric",
            params={"symbol": str(ticker), "metric": "all"},
            headers=headers,
        )
        if not isinstance(metric_payload, Mapping):
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_METRICS, str(ticker), "unexpected non-object JSON payload"
            )
        if metric_payload.get("error"):
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_METRICS, str(ticker), f"API error: {metric_payload['error']}"
            )
        snapshot = parse_finnhub_metrics(
            ticker,
            metric_payload,
            observed_at=observed_at,
            currency=reporting_currency,
        )
        if snapshot is None:
            return False
        return self._store.upsert_fundamentals_snapshot(snapshot)

    def _ingest_finnhub_filings_for_ticker(
        self,
        client: httpx.Client,
        ticker: UsTicker,
        *,
        observed_at: datetime,
        filing_from: date,
        filing_to: date,
    ) -> int:
        base_url = self._settings.finnhub_base_url.rstrip("/")
        headers = {"X-Finnhub-Token": self._credentials.finnhub_api_key}
        self._pace_finnhub()
        filings_payload = self._get_json(
            client,
            source=UsDataSource.FINNHUB_FILINGS,
            target=str(ticker),
            url=f"{base_url}/stock/filings",
            params={
                "symbol": str(ticker),
                "from": filing_from.isoformat(),
                "to": filing_to.isoformat(),
            },
            headers=headers,
        )
        if isinstance(filings_payload, Mapping) and filings_payload.get("error"):
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_FILINGS, str(ticker), f"API error: {filings_payload['error']}"
            )
        if not isinstance(filings_payload, Sequence) or isinstance(filings_payload, (str, bytes)):
            raise UsSourceFetchError(
                UsDataSource.FINNHUB_FILINGS, str(ticker), "unexpected non-array JSON payload"
            )
        filings = parse_finnhub_filings(ticker, filings_payload, observed_at=observed_at)
        return self._store.upsert_sec_filings(filings)

    def _resolve_target_tickers(
        self, requested: Sequence[UsTicker] | None
    ) -> tuple[UsTicker, ...]:
        universe = self._store.list_tracked_universe()
        active_tickers = tuple(item.us_ticker for item in universe)
        if not active_tickers:
            raise ValueError(
                "No active US tickers found in v_us_tracked_universe; run tw-seed-links first."
            )
        if requested is None:
            return active_tickers

        active_set = set(active_tickers)
        unknown = [str(t) for t in requested if t not in active_set]
        if unknown:
            raise ValueError(
                f"Requested tickers are not in active tracked universe: {', '.join(unknown)}"
            )
        return tuple(requested)

    @contextmanager
    def _managed_http_client(self) -> Iterator[httpx.Client]:
        if self._http_client is not None:
            yield self._http_client
            return
        with httpx.Client(
            timeout=self._settings.http_timeout_seconds,
            follow_redirects=True,
            headers={"User-Agent": "finance-pipeline/0.2 (+US Market Ingestion)"},
        ) as client:
            yield client

    def _ingest_alpaca_phase(
        self,
        client: httpx.Client,
        target_tickers: Sequence[UsTicker],
        *,
        observed_at: datetime,
        backfill_days: int | None,
        failures: list[str],
    ) -> BarUpsertResult:
        try:
            return self._ingest_alpaca_bars(
                client,
                target_tickers,
                observed_at=observed_at,
                backfill_days=backfill_days,
            )
        except UsSourceFetchError as exc:
            logger.error("Alpaca bars ingestion failed: %s", exc)
            failures.append(str(exc))
            return BarUpsertResult(bars_upserted=0, bars_unchanged=0)

    def _ingest_finnhub_for_ticker(
        self,
        client: httpx.Client,
        ticker: UsTicker,
        *,
        observed_at: datetime,
        filing_from: date,
        filing_to: date,
        failures: list[str],
    ) -> tuple[int, int, int]:
        fundamentals_inserted = 0
        fundamentals_unchanged = 0
        filings_upserted = 0

        try:
            if self._ingest_finnhub_metrics_for_ticker(client, ticker, observed_at=observed_at):
                fundamentals_inserted = 1
            else:
                fundamentals_unchanged = 1
        except UsSourceFetchError as exc:
            logger.error("Finnhub metrics failed for %s: %s", ticker, exc)
            failures.append(str(exc))

        try:
            filings_upserted = self._ingest_finnhub_filings_for_ticker(
                client,
                ticker,
                observed_at=observed_at,
                filing_from=filing_from,
                filing_to=filing_to,
            )
        except UsSourceFetchError as exc:
            logger.error("Finnhub filings failed for %s: %s", ticker, exc)
            failures.append(str(exc))

        return fundamentals_inserted, fundamentals_unchanged, filings_upserted

    def run_daily(
        self,
        *,
        observed_at: datetime | None = None,
        backfill_days: int | None = None,
        tickers: Sequence[UsTicker] | None = None,
    ) -> UsIngestionSummary:
        """Ingest Alpaca EOD bars + Finnhub metrics/filings for the active US universe."""
        started_at = observed_at or datetime.now(UTC)
        if started_at.tzinfo is None or started_at.utcoffset() is None:
            raise ValueError("observed_at must be timezone-aware")

        self._store.ensure_schema()
        target_tickers = self._resolve_target_tickers(tickers)

        failures: list[str] = []
        fundamentals_inserted = 0
        fundamentals_unchanged = 0
        filings_upserted = 0

        with self._managed_http_client() as client:
            bar_result = self._ingest_alpaca_phase(
                client,
                target_tickers,
                observed_at=started_at,
                backfill_days=backfill_days,
                failures=failures,
            )
            filing_watermarks = self._store.get_latest_filing_dates(target_tickers)
            filing_to = started_at.date()
            default_filing_from = filing_to - timedelta(days=self._settings.us_filings_lookback_days)

            for ticker in target_tickers:
                watermark = filing_watermarks.get(ticker)
                filing_from = (
                    watermark - timedelta(days=self._settings.us_incremental_overlap_days)
                    if watermark is not None and backfill_days is None
                    else default_filing_from
                )
                inserted, unchanged, filings = self._ingest_finnhub_for_ticker(
                    client,
                    ticker,
                    observed_at=started_at,
                    filing_from=filing_from,
                    filing_to=filing_to,
                    failures=failures,
                )
                fundamentals_inserted += inserted
                fundamentals_unchanged += unchanged
                filings_upserted += filings

        summary = UsIngestionSummary(
            universe_size=len(target_tickers),
            bars_upserted=bar_result.bars_upserted,
            bars_unchanged=bar_result.bars_unchanged,
            fundamentals_inserted=fundamentals_inserted,
            fundamentals_unchanged=fundamentals_unchanged,
            filings_upserted=filings_upserted,
            failures=tuple(failures),
            started_at=started_at,
        )
        if failures:
            raise UsSystemicIngestionError(failures, summary)
        return summary
