from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

import pytest

from finance_pipeline.config import DEFAULT_ENTITY_LINKS_SEED_PATH
from finance_pipeline.domain import load_entity_links_seed, parse_us_ticker
from finance_pipeline.store import SignalStore
from finance_pipeline.us_domain import (
    UniverseGroup,
    parse_alpaca_bars_page,
    parse_finnhub_filings,
    parse_finnhub_metrics,
)
from finance_pipeline.us_store import UsMarketStore

pytestmark = pytest.mark.integration


def test_us_universe_derivation_idempotent_upserts_and_pit_reads(clean_db: str) -> None:
    signal_store = SignalStore(clean_db)
    signal_store.ensure_schema()
    signal_store.sync_entity_links(load_entity_links_seed(DEFAULT_ENTITY_LINKS_SEED_PATH))

    us_store = UsMarketStore(clean_db)
    universe = us_store.list_tracked_universe()
    adr_tickers = {u.us_ticker for u in universe if u.universe_group is UniverseGroup.TW_ADR}
    supply_tickers = {
        u.us_ticker for u in universe if u.universe_group is UniverseGroup.US_SUPPLY_CHAIN
    }
    assert adr_tickers == {
        parse_us_ticker(t) for t in ("TSM", "UMC", "ASX", "CHT", "IMOS")
    }
    assert parse_us_ticker("NVDA") in supply_tickers
    assert parse_us_ticker("AAPL") in supply_tickers

    tsm = parse_us_ticker("TSM")
    t1 = datetime(2026, 3, 14, 22, 0, tzinfo=UTC)
    bars, _ = parse_alpaca_bars_page(
        {
            "bars": {
                "TSM": [
                    {
                        "t": "2026-03-12T04:00:00Z",
                        "o": 190.0,
                        "h": 193.0,
                        "l": 189.0,
                        "c": 192.0,
                        "v": 100000,
                    },
                    {
                        "t": "2026-03-13T04:00:00Z",
                        "o": 192.0,
                        "h": 196.0,
                        "l": 191.0,
                        "c": 195.0,
                        "v": 120000,
                    },
                ]
            }
        },
        observed_at=t1,
    )
    res1 = us_store.upsert_daily_bars(bars)
    res2 = us_store.upsert_daily_bars(bars)
    assert res1.bars_upserted == 2
    assert res2.bars_upserted == 0 and res2.bars_unchanged == 2

    # PiT cutoff: 2026-03-13 15:59 EDT (19:59 UTC) must NOT see Mar 13 close
    bars_before_close = us_store.get_bars(tsm, as_of=datetime(2026, 3, 13, 19, 59, tzinfo=UTC))
    assert [b.trade_date for b in bars_before_close] == [date(2026, 3, 12)]

    # 2026-03-13 16:00 EDT (20:00 UTC) sees Mar 13 close
    bars_after_close = us_store.get_bars(tsm, as_of=datetime(2026, 3, 13, 20, 0, tzinfo=UTC))
    assert [b.trade_date for b in bars_after_close] == [date(2026, 3, 12), date(2026, 3, 13)]

    # Fundamentals idempotency, reporting currency round-trip & PiT
    snap1 = parse_finnhub_metrics(
        tsm,
        {"metric": {"peTTM": 25.0, "marketCapitalization": 53550332}},
        observed_at=t1,
        currency="TWD",
    )
    assert snap1 is not None
    assert us_store.upsert_fundamentals_snapshot(snap1) is True
    assert us_store.upsert_fundamentals_snapshot(snap1) is False

    t2 = datetime(2026, 3, 15, 22, 0, tzinfo=UTC)
    snap2 = parse_finnhub_metrics(
        tsm,
        {"metric": {"peTTM": 26.5, "marketCapitalization": 54000000}},
        observed_at=t2,
        currency="TWD",
    )
    assert snap2 is not None
    assert us_store.upsert_fundamentals_snapshot(snap2) is True

    pit_snap = us_store.get_latest_fundamentals(tsm, as_of=t1)
    assert pit_snap is not None
    assert pit_snap.pe_ttm == Decimal("25.0000")
    assert pit_snap.currency == "TWD"
    assert pit_snap.market_cap_m == Decimal("53550332.0000")

    # SEC filings PiT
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
        observed_at=t1,
    )
    assert us_store.upsert_sec_filings(filings) == 1
    assert us_store.get_sec_filings(tsm, as_of=datetime(2026, 3, 10, 11, 0, tzinfo=UTC)) == []
    assert len(us_store.get_sec_filings(tsm, as_of=datetime(2026, 3, 10, 13, 0, tzinfo=UTC))) == 1

    # Read-only guard
    ro_store = UsMarketStore(clean_db, read_only=True)
    assert len(ro_store.list_tracked_universe()) > 0
    with pytest.raises(PermissionError):
        ro_store.upsert_daily_bars(bars)
