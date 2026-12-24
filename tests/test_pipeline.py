from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import httpx
import pytest

from finance_pipeline.config import Settings
from finance_pipeline.domain import (
    EntityLink,
    Market,
    MarketIngestionResult,
    ObservedAtPrecision,
    RawParseResult,
    SourceOrigin,
    SystemicIngestionError,
)
from finance_pipeline.pipeline import RevenuePipeline
from finance_pipeline.store import SignalStore


class _FakeStore:
    def __init__(self) -> None:
        self.schema_ensured = False
        self.synced_links: list[EntityLink] = []
        self.ingested: list[RawParseResult] = []

    def ensure_schema(self) -> None:
        self.schema_ensured = True

    def sync_entity_links(self, links: Sequence[EntityLink]) -> int:
        self.synced_links = list(links)
        return len(links)

    def ingest_snapshot(
        self,
        parsed: RawParseResult,
        *,
        force_reprocess: bool = False,
    ) -> MarketIngestionResult:
        _ = force_reprocess
        self.ingested.append(parsed)
        return MarketIngestionResult(
            market=parsed.snapshot.market,
            snapshot_skipped=False,
            rows_parsed=len(parsed.records),
            rows_inserted=len(parsed.records),
            rows_unchanged=0,
            signals_emitted=1,
            links_upserted=2,
            rows_quarantined=len(parsed.quarantined),
            quarantine_cleared=0,
        )


def _valid_payload() -> bytes:
    return json.dumps(
        [
            {
                "出表日期": "1150310",
                "資料年月": "11502",
                "公司代號": "2330",
                "公司名稱": "台積電",
                "產業別": "半導體業",
                "營業收入-當月營收": "260000000",
                "營業收入-上月營收": "290000000",
                "營業收入-去年當月營收": "192300000",
                "營業收入-上月比較增減(%)": "-10.34",
                "營業收入-去年同月增減(%)": "35.2",
                "累計營業收入-當月累計營收": "550000000",
                "累計營業收入-去年累計營收": "428300000",
                "累計營業收入-前期比較增減(%)": "28.4",
                "備註": "-",
            }
        ]
    ).encode("utf-8")


def test_run_daily_flushes_healthy_market_before_raising_systemic_error() -> None:
    attempts: dict[str, int] = {"twse": 0, "tpex": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if "twse" in str(request.url):
            attempts["twse"] += 1
            if attempts["twse"] == 1:
                return httpx.Response(503, text="temporary outage")
            return httpx.Response(200, content=_valid_payload())
        attempts["tpex"] += 1
        return httpx.Response(502, text="persistent outage")

    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        HTTP_MAX_RETRIES=2,
        HTTP_BACKOFF_SECONDS=0.0,
    )
    fake_store = _FakeStore()
    client = httpx.Client(transport=httpx.MockTransport(handler))
    pipeline = RevenuePipeline(
        settings=settings,
        store=cast(SignalStore, fake_store),
        http_client=client,
        sleep_fn=lambda _: None,
    )

    with pytest.raises(SystemicIngestionError) as exc_info:
        pipeline.run_daily(observed_at=datetime(2026, 3, 10, 11, 0, tzinfo=UTC))

    # TWSE retried once and succeeded + flushed; TPEx exhausted retries and raised
    assert attempts == {"twse": 2, "tpex": 2}
    assert fake_store.schema_ensured is True
    assert len(fake_store.ingested) == 1
    assert fake_store.ingested[0].snapshot.market is Market.TWSE
    assert len(exc_info.value.summary.results) == 1
    assert len(exc_info.value.summary.failed_markets) == 1
    assert exc_info.value.summary.failed_markets[0][0] is Market.TPEX


def test_run_daily_retries_every_5xx_status() -> None:
    attempts: dict[str, int] = {"twse": 0, "tpex": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if "twse" in str(request.url):
            attempts["twse"] += 1
            if attempts["twse"] == 1:
                return httpx.Response(501, text="temporary outage")
            return httpx.Response(200, content=_valid_payload())
        attempts["tpex"] += 1
        return httpx.Response(200, content=_valid_payload())

    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        HTTP_MAX_RETRIES=2,
        HTTP_BACKOFF_SECONDS=0.0,
    )
    pipeline = RevenuePipeline(
        settings=settings,
        store=cast(SignalStore, _FakeStore()),
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep_fn=lambda _: None,
    )

    summary = pipeline.run_daily(observed_at=datetime(2026, 3, 10, 11, 0, tzinfo=UTC))

    assert attempts == {"twse": 2, "tpex": 1}
    assert len(summary.results) == 2


def test_ingest_archive_routes_backfill_metadata() -> None:
    settings = Settings(_env_file=None)  # type: ignore[call-arg]
    fake_store = _FakeStore()
    pipeline = RevenuePipeline(
        settings=settings,
        store=cast(SignalStore, fake_store),
    )

    result = pipeline.ingest_archive(
        market=Market.TWSE,
        raw_bytes=_valid_payload(),
        observed_at=datetime(2025, 3, 10, 15, 59, 59, tzinfo=UTC),
    )

    assert result.rows_inserted == 1
    assert len(fake_store.ingested) == 1
    snap = fake_store.ingested[0].snapshot
    assert snap.source_origin is SourceOrigin.HISTORICAL_BACKFILL
    assert snap.observed_at_precision is ObservedAtPrecision.ESTIMATED_FILING_DEADLINE
    assert Path(settings.resolved_entity_links_seed_path()).exists()
