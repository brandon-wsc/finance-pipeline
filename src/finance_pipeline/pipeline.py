from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime

import httpx

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.domain import (
    IngestionSummary,
    Market,
    MarketIngestionResult,
    ObservedAtPrecision,
    SourceFetchError,
    SourceOrigin,
    SystemicIngestionError,
    load_entity_links_seed,
    parse_snapshot_payload,
)
from finance_pipeline.store import SignalStore

logger = logging.getLogger(__name__)


def _is_retryable_status(status_code: int) -> bool:
    return status_code == 429 or 500 <= status_code < 600


class RevenuePipeline:
    """Orchestrates TWSE/TPEx OpenAPI fetching, seed sync, backfill, and fail-loud alerting.

    Owns the single HTTP retry layer (no Prefect task retries multiplied onto backoff).
    """

    def __init__(
        self,
        settings: Settings,
        store: SignalStore,
        *,
        http_client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self._settings = settings
        self._store = store
        self._http_client = http_client
        self._sleep = sleep_fn

    @classmethod
    def from_settings(
        cls,
        settings: Settings | None = None,
        *,
        http_client: httpx.Client | None = None,
    ) -> RevenuePipeline:
        resolved = settings or get_settings()
        return cls(
            settings=resolved,
            store=SignalStore.from_settings(resolved),
            http_client=http_client,
        )

    def _market_urls(self) -> tuple[tuple[Market, str], ...]:
        return (
            (Market.TWSE, self._settings.twse_url),
            (Market.TPEX, self._settings.tpex_url),
        )

    @contextmanager
    def _open_http_client(self) -> Iterator[httpx.Client]:
        if self._http_client is not None:
            yield self._http_client
            return
        with httpx.Client(
            timeout=self._settings.http_timeout_seconds,
            follow_redirects=True,
            headers={"User-Agent": "finance-pipeline/0.2 (+TWSE/TPEx OpenAPI)"},
        ) as client:
            yield client

    def _attempt_fetch_market(
        self,
        client: httpx.Client,
        market: Market,
        url: str,
        *,
        can_retry: bool,
    ) -> bytes | str:
        try:
            response = client.get(url)
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            detail = f"transport error: {exc}"
            if can_retry:
                return detail
            raise SourceFetchError(market, url, detail) from exc

        if response.status_code == 200:
            if not response.content:
                raise SourceFetchError(market, url, "HTTP 200 with empty body")
            return response.content

        detail = f"HTTP {response.status_code}"
        if _is_retryable_status(response.status_code) and can_retry:
            return detail
        raise SourceFetchError(market, url, detail)

    def _fetch_market(self, market: Market, url: str) -> bytes:
        max_attempts = self._settings.http_max_retries
        last_error = "unknown fetch error"
        with self._open_http_client() as client:
            for attempt in range(1, max_attempts + 1):
                result = self._attempt_fetch_market(
                    client, market, url, can_retry=attempt < max_attempts
                )
                if isinstance(result, bytes):
                    return result
                last_error = result
                self._sleep(self._settings.http_backoff_seconds * (2 ** (attempt - 1)))

        raise SourceFetchError(market, url, last_error)

    def run_daily(
        self,
        *,
        observed_at: datetime | None = None,
        force_reprocess: bool = False,
    ) -> IngestionSummary:
        """Fetch TWSE and TPEx independently, flush healthy markets, then fail loud if any failed."""
        started_at = observed_at or datetime.now(UTC)
        if started_at.tzinfo is None or started_at.utcoffset() is None:
            raise ValueError("observed_at must be timezone-aware")

        self._store.ensure_schema()
        seed_path = self._settings.resolved_entity_links_seed_path()
        links = load_entity_links_seed(seed_path)
        synced_count = self._store.sync_entity_links(links)
        logger.info("Verified schema and synced %d active TW-US entity links.", synced_count)

        results: list[MarketIngestionResult] = []
        failed_markets: list[tuple[Market, str]] = []
        reasons: list[str] = []

        for market, url in self._market_urls():
            try:
                raw_bytes = self._fetch_market(market, url)
                parsed = parse_snapshot_payload(
                    market=market,
                    raw_bytes=raw_bytes,
                    source_url=url,
                    observed_at=started_at,
                    source_origin=SourceOrigin.LIVE_OPENAPI,
                    observed_at_precision=ObservedAtPrecision.EXACT,
                )
                result = self._store.ingest_snapshot(parsed, force_reprocess=force_reprocess)
                results.append(result)
                logger.info(
                    "%s ingested: skipped=%s parsed=%d inserted=%d unchanged=%d "
                    "signals=%d links=%d quarantined=%d",
                    market.value,
                    result.snapshot_skipped,
                    result.rows_parsed,
                    result.rows_inserted,
                    result.rows_unchanged,
                    result.signals_emitted,
                    result.links_upserted,
                    result.rows_quarantined,
                )
            except Exception as exc:
                reason = f"{market.value} ingestion failed: {exc}"
                logger.error(reason)
                reasons.append(reason)
                failed_markets.append((market, str(exc)))

        summary = IngestionSummary(
            results=tuple(results),
            failed_markets=tuple(failed_markets),
            started_at=started_at,
        )
        if reasons:
            raise SystemicIngestionError(reasons, summary=summary)
        return summary

    def ingest_archive(
        self,
        *,
        market: Market,
        raw_bytes: bytes,
        observed_at: datetime,
        source_origin: SourceOrigin = SourceOrigin.HISTORICAL_BACKFILL,
        observed_at_precision: ObservedAtPrecision = ObservedAtPrecision.ESTIMATED_FILING_DEADLINE,
        source_url: str = "backfill://local",
        force_reprocess: bool = False,
    ) -> MarketIngestionResult:
        """Ingest a historical or offline snapshot through the exact same SCD2 + signal path."""
        self._store.ensure_schema()
        parsed = parse_snapshot_payload(
            market=market,
            raw_bytes=raw_bytes,
            source_url=source_url,
            observed_at=observed_at,
            source_origin=source_origin,
            observed_at_precision=observed_at_precision,
        )
        return self._store.ingest_snapshot(parsed, force_reprocess=force_reprocess)
