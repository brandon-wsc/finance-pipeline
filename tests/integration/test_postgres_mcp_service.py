from __future__ import annotations

import json
from datetime import UTC, datetime

import psycopg
import pytest

from finance_pipeline.config import DEFAULT_ENTITY_LINKS_SEED_PATH
from finance_pipeline.domain import (
    Market,
    ObservedAtPrecision,
    SourceOrigin,
    load_entity_links_seed,
    parse_snapshot_payload,
    parse_us_ticker,
)
from finance_pipeline.mcp.schemas import (
    CrossMarketSignalsResponse,
    McpErrorPayload,
    RevenueEventReactionsResponse,
    TrackedUniverseResponse,
    UsTickerBriefResponse,
)
from finance_pipeline.mcp.service import ReadOnlyMarketService
from finance_pipeline.store import SignalStore
from finance_pipeline.us_domain import (
    parse_alpaca_bars_page,
    parse_finnhub_filings,
    parse_finnhub_metrics,
)
from finance_pipeline.us_store import UsMarketStore

pytestmark = pytest.mark.integration


def test_read_only_mcp_service_end_to_end_and_postgres_ro_enforcement(clean_db: str) -> None:
    writer_signal = SignalStore(clean_db)
    writer_signal.ensure_schema()
    writer_signal.sync_entity_links(load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH))

    tw_payload = json.dumps(
        [
            {
                "出表日期": "1150310",
                "資料年月": "11502",
                "公司代號": "2330",
                "公司名稱": "台積電",
                "產業別": "半導體業",
                "營業收入-當月營收": "260000000",
                "營業收入-上月營收": "280000000",
                "營業收入-去年當月營收": "180000000",
                "營業收入-上月比較增減(%)": "-7.14",
                "營業收入-去年同月增減(%)": "44.44",
                "累計營業收入-當月累計營收": "540000000",
                "累計營業收入-去年累計營收": "390000000",
                "累計營業收入-前期比較增減(%)": "38.46",
                "備註": "",
            }
        ],
        ensure_ascii=False,
    )
    parsed_tw = parse_snapshot_payload(
        market=Market.TWSE,
        raw_bytes=tw_payload.encode("utf-8"),
        source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
        observed_at=datetime(2026, 3, 10, 12, 0, tzinfo=UTC),
        source_origin=SourceOrigin.LIVE_OPENAPI,
        observed_at_precision=ObservedAtPrecision.EXACT,
    )
    writer_signal.ingest_snapshot(parsed_tw)

    writer_us = UsMarketStore(clean_db)
    obs = datetime(2026, 3, 17, 22, 0, tzinfo=UTC)
    bars, _ = parse_alpaca_bars_page(
        {
            "bars": {
                "TSM": [
                    {"t": "2026-03-09T04:00:00Z", "o": 190, "h": 192, "l": 189, "c": 191, "v": 10000},
                    {"t": "2026-03-10T04:00:00Z", "o": 192, "h": 196, "l": 191, "c": 195, "v": 12000},
                    {"t": "2026-03-11T04:00:00Z", "o": 195, "h": 198, "l": 194, "c": 197, "v": 11000},
                    {"t": "2026-03-12T04:00:00Z", "o": 197, "h": 200, "l": 196, "c": 199, "v": 13000},
                    {"t": "2026-03-13T04:00:00Z", "o": 199, "h": 202, "l": 198, "c": 201, "v": 14000},
                    {"t": "2026-03-16T04:00:00Z", "o": 201, "h": 205, "l": 200, "c": 204, "v": 15000},
                    {"t": "2026-03-17T04:00:00Z", "o": 204, "h": 207, "l": 203, "c": 206, "v": 16000},
                ],
                "NVDA": [
                    {"t": "2026-03-09T04:00:00Z", "o": 120, "h": 122, "l": 119, "c": 121, "v": 50000},
                    {"t": "2026-03-10T04:00:00Z", "o": 122, "h": 125, "l": 121, "c": 124, "v": 60000},
                    {"t": "2026-03-11T04:00:00Z", "o": 124, "h": 127, "l": 123, "c": 126, "v": 55000},
                    {"t": "2026-03-12T04:00:00Z", "o": 126, "h": 128, "l": 125, "c": 127, "v": 52000},
                    {"t": "2026-03-13T04:00:00Z", "o": 127, "h": 130, "l": 126, "c": 129, "v": 58000},
                    {"t": "2026-03-16T04:00:00Z", "o": 129, "h": 132, "l": 128, "c": 131, "v": 61000},
                    {"t": "2026-03-17T04:00:00Z", "o": 131, "h": 134, "l": 130, "c": 133, "v": 62000},
                ],
            }
        },
        observed_at=obs,
    )
    writer_us.upsert_daily_bars(bars)

    tsm = parse_us_ticker("TSM")
    snap = parse_finnhub_metrics(
        tsm,
        {"metric": {"peTTM": 25.0, "marketCapitalization": 53550332, "52WeekHigh": 2590}},
        observed_at=obs,
        currency="TWD",
    )
    assert snap is not None
    writer_us.upsert_fundamentals_snapshot(snap)

    filings = parse_finnhub_filings(
        tsm,
        [
            {
                "accessNumber": "0001046179-26-000041",
                "cik": "0001046179",
                "form": "6-K",
                "filedDate": "2026-03-10",
                "acceptedDate": "2026-03-10 08:00:00",
                "reportUrl": "https://sec.gov/6k",
            }
        ],
        observed_at=obs,
    )
    writer_us.upsert_sec_filings(filings)

    ro_signal = SignalStore(clean_db, read_only=True)
    ro_us = UsMarketStore(clean_db, read_only=True)
    service = ReadOnlyMarketService(ro_signal, ro_us)

    # Postgres session-level read-only enforcement check
    with ro_signal._connect() as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            cur.execute("DELETE FROM tw_us_entity_links;")
        conn.rollback()

    with ro_us._connect() as conn, conn.cursor() as cur:
        with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            cur.execute("DELETE FROM us_daily_bars;")
        conn.rollback()

    universe = service.list_tracked_universe(group="all")
    assert isinstance(universe, TrackedUniverseResponse)
    assert universe.count >= 10
    assert universe.meta.freshness.tw_latest_period == "2026-02"

    brief = service.get_us_ticker_brief("TSM", as_of="2026-03-17")
    assert isinstance(brief, UsTickerBriefResponse)
    assert brief.price_summary.latest_close_usd == 206.0
    assert brief.fundamentals is not None and brief.fundamentals.pe_ttm == 25.0
    assert brief.fundamentals.currency == "TWD"
    assert brief.meta.currencies.us_fundamentals == "TWD"
    assert brief.price_summary.drawdown_from_52w_high_pct is None
    assert "us_fundamentals_non_usd_reporting_currency" in brief.meta.warnings
    assert len(brief.recent_filings) == 1
    assert len(brief.adr_tw_revenue) == 1
    assert brief.signal_consensus.positive_count >= 1

    reactions = service.get_revenue_event_reactions("NVDA", as_of="2026-03-17")
    assert isinstance(reactions, RevenueEventReactionsResponse)
    assert reactions.summary.event_count >= 1
    assert reactions.events[0].ret_t5_pct is not None and reactions.events[0].ret_t5_pct > 0

    signals = service.query_cross_market_signals(
        us_tickers=["NVDA"],
        impact_direction="positive",
        exclude_lny_distorted=True,
    )
    assert isinstance(signals, CrossMarketSignalsResponse)
    assert signals.count >= 1

    err = service.get_us_ticker_brief("TSLA")
    assert isinstance(err, McpErrorPayload)
    assert err.error_code == "TICKER_NOT_TRACKED"
    assert "TSM" in err.tracked_universe
