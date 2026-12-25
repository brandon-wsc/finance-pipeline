from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from finance_pipeline.domain import (
    CrossMarketSignal,
    ImpactDirection,
    LinkKind,
    SignalKind,
    SignalUsLink,
    SignalView,
    YearMonth,
    parse_tw_code,
    parse_us_ticker,
)
from finance_pipeline.us_domain import (
    UsApiCredentials,
    UsDailyBar,
    compute_event_reactions,
    compute_signal_consensus,
    compute_trailing_returns,
    effective_us_trade_date,
    parse_alpaca_bars_page,
    parse_finnhub_filings,
    parse_finnhub_metrics,
    parse_finnhub_profile_currency,
    parse_iso_currency,
)


def _bar(ticker: str, d: date, close: str) -> UsDailyBar:
    c = Decimal(close).quantize(Decimal("0.0001"))
    return UsDailyBar(
        us_ticker=parse_us_ticker(ticker),
        trade_date=d,
        open_usd=c,
        high_usd=c + Decimal("1.0000"),
        low_usd=c - Decimal("1.0000"),
        close_usd=c,
        volume=100_000,
        vwap_usd=c,
        trade_count=500,
        observed_at=datetime(2026, 3, 20, 22, 0, tzinfo=UTC),
        content_sha256="a" * 64,  # type: ignore[arg-type]
    )


def test_effective_us_trade_date_respects_est_and_edt_1600_cutoff() -> None:
    # Winter (EST = UTC-5): 16:00 ET == 21:00 UTC
    assert effective_us_trade_date(datetime(2026, 1, 15, 20, 59, tzinfo=UTC)) == date(2026, 1, 14)
    assert effective_us_trade_date(datetime(2026, 1, 15, 21, 0, tzinfo=UTC)) == date(2026, 1, 15)

    # Summer (EDT = UTC-4): 16:00 ET == 20:00 UTC
    assert effective_us_trade_date(datetime(2026, 7, 15, 19, 59, tzinfo=UTC)) == date(2026, 7, 14)
    assert effective_us_trade_date(datetime(2026, 7, 15, 20, 0, tzinfo=UTC)) == date(2026, 7, 15)


def test_parse_alpaca_bars_page_multi_symbol_and_deterministic_hash() -> None:
    observed_at = datetime(2026, 3, 15, 22, 0, tzinfo=UTC)
    payload = {
        "bars": {
            "TSM": [
                {
                    "t": "2026-03-13T04:00:00Z",
                    "o": 191.5,
                    "h": 195.25,
                    "l": 190.1,
                    "c": 194.25,
                    "v": 1234567,
                    "vw": 193.4,
                    "n": 8120,
                }
            ],
            "NVDA": [
                {
                    "t": "2026-03-13T04:00:00Z",
                    "o": 130.0,
                    "h": 135.0,
                    "l": 129.0,
                    "c": 134.5,
                    "v": 9876543,
                    "vw": 132.8,
                    "n": 25000,
                }
            ],
        },
        "next_page_token": "tok_page_2",
    }

    bars1, next_token = parse_alpaca_bars_page(payload, observed_at=observed_at)
    bars2, _ = parse_alpaca_bars_page(
        payload, observed_at=observed_at + timedelta(hours=24)
    )

    assert next_token == "tok_page_2"
    assert len(bars1) == 2
    assert bars1[0].trade_date == date(2026, 3, 13)
    assert bars1[0].close_usd == Decimal("194.2500")
    assert bars1[0].content_sha256 == bars2[0].content_sha256


def test_parse_finnhub_metrics_handles_nan_and_empty_payload() -> None:
    observed_at = datetime(2026, 3, 15, 22, 5, tzinfo=UTC)
    tsm = parse_us_ticker("TSM")

    assert parse_finnhub_metrics(tsm, {"metric": {}}, observed_at=observed_at) is None

    payload = {
        "metric": {
            "marketCapitalization": 1007400.25,
            "peTTM": 27.45,
            "epsTTM": 7.0765,
            "52WeekHigh": 202.6,
            "52WeekLow": 134.25,
            "52WeekHighDate": "2026-02-20",
            "52WeekLowDate": "2025-04-08",
            "revenueGrowthTTMYoy": 33.8,
            "grossMarginTTM": 56.1,
            "operatingMarginTTM": 45.7,
            "roeTTM": float("nan"),
            "beta": 1.28,
            "dividendYieldIndicatedAnnual": 1.42,
        }
    }
    snap1 = parse_finnhub_metrics(tsm, payload, observed_at=observed_at, currency="TWD")
    snap2 = parse_finnhub_metrics(
        tsm, payload, observed_at=observed_at + timedelta(days=1), currency="twd"
    )
    snap_usd = parse_finnhub_metrics(tsm, payload, observed_at=observed_at, currency="USD")
    assert snap1 is not None and snap2 is not None and snap_usd is not None
    assert snap1.currency == "TWD"
    assert snap1.market_cap_m == Decimal("1007400.2500")
    assert snap1.pe_ttm == Decimal("27.4500")
    assert snap1.roe_ttm_pct is None
    assert snap1.content_sha256 == snap2.content_sha256
    assert snap1.content_sha256 != snap_usd.content_sha256

    assert parse_finnhub_profile_currency({"currency": " twd "}) == "TWD"
    assert parse_finnhub_profile_currency({"currency": ""}) is None
    assert parse_finnhub_profile_currency({"currency": "US"}) is None
    assert parse_finnhub_profile_currency({}) is None
    with pytest.raises(ValueError, match="Invalid ISO currency"):
        parse_iso_currency("123")


def test_parse_finnhub_filings_filters_form4_and_normalizes_et_to_utc() -> None:
    observed_at = datetime(2026, 3, 15, 22, 5, tzinfo=UTC)
    tsm = parse_us_ticker("TSM")
    raw_filings = [
        {
            "accessNumber": "0001046179-26-000041",
            "cik": "0001046179",
            "form": "6-K",
            "filedDate": "2026-03-10 00:00:00",
            "acceptedDate": "2026-03-10 07:32:14",  # EDT (UTC-4) -> 11:32:14 UTC
            "reportUrl": "https://www.sec.gov/Archives/edgar/data/1046179/r.htm",
            "filingUrl": "https://www.sec.gov/Archives/edgar/data/1046179/f.htm",
        },
        {
            "accessNumber": "0001046179-26-000041",  # duplicate accessNumber
            "cik": "0001046179",
            "form": "6-K",
            "filedDate": "2026-03-10",
            "acceptedDate": "2026-03-10 07:32:14",
        },
        {
            "accessNumber": "0001046179-26-000099",
            "cik": "0001046179",
            "form": "4",  # insider trade noise -> filtered out by default
            "filedDate": "2026-03-11",
            "acceptedDate": "2026-03-11 16:05:00",
        },
    ]

    filings = parse_finnhub_filings(tsm, raw_filings, observed_at=observed_at)
    assert len(filings) == 1
    assert filings[0].form == "6-K"
    assert filings[0].filed_date == date(2026, 3, 10)
    assert filings[0].accepted_at == datetime(2026, 3, 10, 11, 32, 14, tzinfo=UTC)


def test_trailing_returns_consensus_and_event_reactions() -> None:
    nvda = parse_us_ticker("NVDA")
    start = date(2026, 3, 2)
    closes = ["100", "102", "105", "106", "108", "110", "112", "115"]
    bars = [_bar("NVDA", start + timedelta(days=i), c) for i, c in enumerate(closes)]

    trailing = compute_trailing_returns(bars, week52_high_usd=Decimal("125.0000"))
    assert trailing.latest_close_usd == Decimal("115.0000")
    assert trailing.ret_1d_pct == Decimal("2.6786")
    assert trailing.ret_5d_pct == Decimal("9.5238")
    assert trailing.drawdown_from_52w_high_pct == Decimal("-8.0000")

    sig = SignalView(
        signal_id=101,
        signal=CrossMarketSignal(
            source_doc_id="tw:2330:2026-02:lny",
            revenue_row_id=1,
            report_type=SignalKind.LNY_COMBINED_JAN_FEB,
            source_ticker=parse_tw_code("2330"),
            source_name="台積電",
            title="TSMC Feb 2026",
            source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
            # 2026-03-03 11:00 UTC == 06:00 EST -> before 16:00 ET close on Mar 3
            # => prior_close is Mar 2 (100), t0 is Mar 3 (102), t+5 is Mar 8 (112)
            published_at=datetime(2026, 3, 3, 11, 0, tzinfo=UTC),
            as_of_period=YearMonth(2026, 2),
            english_summary="Strong Jan-Feb revenue",
            tags=("lny_combined_jan_feb",),
            payload={"ytd_yoy_pct": "39.20"},
        ),
        links=(
            SignalUsLink(
                us_ticker=nvda,
                mapping_type=LinkKind.CUSTOMER,
                confidence=0.95,
                impact_direction=ImpactDirection.POSITIVE,
                relationship="Primary AI GPU foundry",
                evidence_quote="YTD YoY +39.20%",
            ),
        ),
    )

    consensus = compute_signal_consensus([sig], nvda)
    assert consensus.positive_count == 1
    assert consensus.consensus_direction is ImpactDirection.POSITIVE
    assert consensus.confidence_weighted_score == Decimal("1.0000")

    study = compute_event_reactions(nvda, [sig], bars)
    assert study.summary.event_count == 1
    ev = study.events[0]
    assert ev.prior_close_date == date(2026, 3, 2)
    assert ev.t0_trade_date == date(2026, 3, 3)
    assert ev.ret_t0_pct == Decimal("2.0000")
    assert ev.ret_t5_pct == Decimal("12.0000")
    assert ev.ret_t20_pct is None
    assert study.summary.avg_ret_t5_on_positive_pct == Decimal("12.0000")
    assert study.summary.hit_rate_t5 == Decimal("1.0000")

    # PiT as_of cutoff on Mar 4 22:00 UTC (after close): sees T0 (Mar 3) and T+1 (Mar 4), NOT T+5 (Mar 8)
    pit_study = compute_event_reactions(
        nvda, [sig], bars, as_of=datetime(2026, 3, 4, 22, 0, tzinfo=UTC)
    )
    assert pit_study.summary.event_count == 1
    pit_ev = pit_study.events[0]
    assert pit_ev.ret_t0_pct == Decimal("2.0000")
    assert pit_ev.ret_t1_pct == Decimal("5.0000")
    assert pit_ev.ret_t5_pct is None


def test_us_api_credentials_rejects_missing_keys() -> None:
    with pytest.raises(ValueError, match="ALPACA_API_KEY"):
        UsApiCredentials(alpaca_api_key="", alpaca_api_secret="sec", finnhub_api_key="fh")
