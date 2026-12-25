from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta, timezone

import httpx
import pytest

from finance_pipeline.config import Settings
from finance_pipeline.domain import TwCode, UsTicker, parse_us_ticker
from finance_pipeline.us_domain import (
    BarUpsertResult,
    TrackedUsEquity,
    UniverseGroup,
    UsApiCredentials,
    UsDailyBar,
    UsFundamentalsSnapshot,
    UsSecFiling,
    UsSystemicIngestionError,
)
from finance_pipeline.us_pipeline import UsMarketPipeline, alpaca_bars_end


def test_alpaca_bars_end_stays_outside_free_plan_sip_embargo() -> None:
    taipei = timezone(timedelta(hours=8))
    observed_at = datetime(2026, 3, 16, 6, 0, tzinfo=taipei)
    assert alpaca_bars_end(observed_at) == "2026-03-15T21:44:00Z"
    # Manual run mid-session (15:00 EDT): end stays 16 minutes behind observed_at.
    assert alpaca_bars_end(datetime(2026, 3, 16, 19, 0, 30, tzinfo=UTC)) == "2026-03-16T18:44:30Z"


class _FakeUsStore:
    def __init__(
        self,
        universe: tuple[TrackedUsEquity, ...],
        bar_watermarks: dict[UsTicker, date] | None = None,
    ) -> None:
        self.universe = universe
        self.bar_watermarks = bar_watermarks or {}
        self.bars: list[UsDailyBar] = []
        self.fundamentals: list[UsFundamentalsSnapshot] = []
        self.filings: list[UsSecFiling] = []
        self.schema_ensured = False

    def ensure_schema(self) -> None:
        self.schema_ensured = True

    def list_tracked_universe(
        self, *, group: UniverseGroup | None = None
    ) -> tuple[TrackedUsEquity, ...]:
        if group is None:
            return self.universe
        return tuple(u for u in self.universe if u.universe_group is group)

    def get_latest_bar_dates(self, tickers: Sequence[UsTicker]) -> dict[UsTicker, date]:
        return {t: self.bar_watermarks[t] for t in tickers if t in self.bar_watermarks}

    def get_latest_filing_dates(self, tickers: Sequence[UsTicker]) -> dict[UsTicker, date]:
        return {}

    def upsert_daily_bars(self, bars: Sequence[UsDailyBar]) -> BarUpsertResult:
        self.bars.extend(bars)
        return BarUpsertResult(bars_upserted=len(bars), bars_unchanged=0)

    def upsert_fundamentals_snapshot(self, snapshot: UsFundamentalsSnapshot) -> bool:
        self.fundamentals.append(snapshot)
        return True

    def upsert_sec_filings(self, filings: Sequence[UsSecFiling]) -> int:
        self.filings.extend(filings)
        return len(filings)


def _universe() -> tuple[TrackedUsEquity, ...]:
    return (
        TrackedUsEquity(
            us_ticker=parse_us_ticker("TSM"),
            universe_group=UniverseGroup.TW_ADR,
            linked_tw_codes=(TwCode("2330"),),
            linked_tw_count=1,
            adr_tw_code=TwCode("2330"),
            adr_tw_name="台積電",
            adr_exchange="NYSE",
            adr_ratio="1:5",
        ),
        TrackedUsEquity(
            us_ticker=parse_us_ticker("NVDA"),
            universe_group=UniverseGroup.US_SUPPLY_CHAIN,
            linked_tw_codes=(TwCode("2330"), TwCode("2317")),
            linked_tw_count=2,
        ),
    )


def test_us_pipeline_happy_path_pagination_and_header_auth() -> None:
    seen_requests: list[httpx.Request] = []
    alpaca_page_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal alpaca_page_calls
        seen_requests.append(request)
        if request.url.path == "/v2/stocks/bars":
            assert request.headers["APCA-API-KEY-ID"] == "ak"
            assert request.headers["APCA-API-SECRET-KEY"] == "as"
            assert request.url.params["feed"] == "sip"
            assert request.url.params["end"] == "2026-03-15T21:44:00Z"
            alpaca_page_calls += 1
            if alpaca_page_calls == 1:
                return httpx.Response(
                    200,
                    json={
                        "bars": {
                            "TSM": [
                                {
                                    "t": "2026-03-13T04:00:00Z",
                                    "o": 190,
                                    "h": 195,
                                    "l": 189,
                                    "c": 194,
                                    "v": 1000,
                                }
                            ]
                        },
                        "next_page_token": "p2",
                    },
                )
            return httpx.Response(
                200,
                json={
                    "bars": {
                        "NVDA": [
                            {
                                "t": "2026-03-13T04:00:00Z",
                                "o": 130,
                                "h": 135,
                                "l": 129,
                                "c": 134,
                                "v": 2000,
                            }
                        ]
                    },
                    "next_page_token": None,
                },
            )

        if request.url.path == "/api/v1/stock/profile2":
            assert request.headers["X-Finnhub-Token"] == "fh"
            assert "token" not in request.url.params
            currency = "TWD" if request.url.params.get("symbol") == "TSM" else "USD"
            return httpx.Response(200, json={"currency": currency})

        if request.url.path == "/api/v1/stock/metric":
            assert request.headers["X-Finnhub-Token"] == "fh"
            assert "token" not in request.url.params
            return httpx.Response(200, json={"metric": {"peTTM": 25.5, "marketCapitalization": 900000}})

        if request.url.path == "/api/v1/stock/filings":
            assert request.headers["X-Finnhub-Token"] == "fh"
            return httpx.Response(
                200,
                json=[
                    {
                        "accessNumber": "0001-26-0001",
                        "cik": "0001",
                        "form": "6-K",
                        "filedDate": "2026-03-10",
                        "acceptedDate": "2026-03-10 08:00:00",
                        "reportUrl": "https://sec.gov/r",
                    }
                ],
            )
        return httpx.Response(404)

    store = _FakeUsStore(_universe())
    settings = Settings(
        ALPACA_API_KEY="ak",
        ALPACA_API_SECRET="as",
        FINNHUB_API_KEY="fh",
        FINNHUB_MIN_INTERVAL_SECONDS=0.0,
        HTTP_BACKOFF_SECONDS=0.0,
    )
    client = httpx.Client(transport=httpx.MockTransport(handler))
    pipeline = UsMarketPipeline(
        settings=settings,
        store=store,  # type: ignore[arg-type]
        credentials=UsApiCredentials("ak", "as", "fh"),
        http_client=client,
        sleep_fn=lambda _: None,
    )

    summary = pipeline.run_daily(observed_at=datetime(2026, 3, 15, 22, 0, tzinfo=UTC))
    assert store.schema_ensured
    assert summary.universe_size == 2
    assert summary.bars_upserted == 2
    assert summary.fundamentals_inserted == 2
    assert summary.filings_upserted == 2
    assert alpaca_page_calls == 2
    assert len(seen_requests) == 8
    currencies_by_ticker = {str(s.us_ticker): s.currency for s in store.fundamentals}
    assert currencies_by_ticker == {"TSM": "TWD", "NVDA": "USD"}


def test_us_pipeline_flushes_healthy_tickers_then_fails_loud() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/stocks/bars":
            return httpx.Response(
                200,
                json={
                    "bars": {
                        "TSM": [
                            {"t": "2026-03-13T04:00:00Z", "o": 190, "h": 195, "l": 189, "c": 194, "v": 1000}
                        ]
                    }
                },
            )
        if request.url.path == "/api/v1/stock/profile2":
            return httpx.Response(200, json={"currency": "USD"})
        if request.url.path == "/api/v1/stock/metric":
            if request.url.params.get("symbol") == "NVDA":
                return httpx.Response(503)
            return httpx.Response(200, json={"metric": {"peTTM": 25.5}})
        if request.url.path == "/api/v1/stock/filings":
            return httpx.Response(200, json=[])
        return httpx.Response(404)

    store = _FakeUsStore(_universe())
    settings = Settings(
        ALPACA_API_KEY="ak",
        ALPACA_API_SECRET="as",
        FINNHUB_API_KEY="fh",
        FINNHUB_MIN_INTERVAL_SECONDS=0.0,
        HTTP_MAX_RETRIES=2,
        HTTP_BACKOFF_SECONDS=0.0,
    )
    pipeline = UsMarketPipeline(
        settings=settings,
        store=store,  # type: ignore[arg-type]
        credentials=UsApiCredentials("ak", "as", "fh"),
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep_fn=lambda _: None,
    )

    with pytest.raises(UsSystemicIngestionError) as exc_info:
        pipeline.run_daily(observed_at=datetime(2026, 3, 15, 22, 0, tzinfo=UTC))

    # Healthy Alpaca bars and TSM fundamentals flushed before raising
    assert len(store.bars) == 1
    assert len(store.fundamentals) == 1
    assert exc_info.value.summary.bars_upserted == 1
    assert exc_info.value.summary.fundamentals_inserted == 1
    assert len(exc_info.value.failures) == 1


def test_us_pipeline_rejects_unknown_ticker_subset() -> None:
    store = _FakeUsStore(_universe())
    pipeline = UsMarketPipeline(
        settings=Settings(FINNHUB_MIN_INTERVAL_SECONDS=0.0),
        store=store,  # type: ignore[arg-type]
        credentials=UsApiCredentials("ak", "as", "fh"),
        http_client=httpx.Client(transport=httpx.MockTransport(lambda _: httpx.Response(200, json={}))),
        sleep_fn=lambda _: None,
    )
    with pytest.raises(ValueError, match="TSLA"):
        pipeline.run_daily(
            observed_at=datetime(2026, 3, 15, 22, 0, tzinfo=UTC),
            tickers=[parse_us_ticker("TSLA")],
        )


def test_us_pipeline_fails_loud_when_profile2_missing_currency() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/stocks/bars":
            return httpx.Response(200, json={"bars": {}})
        if request.url.path == "/api/v1/stock/profile2":
            return httpx.Response(200, json={})
        if request.url.path == "/api/v1/stock/filings":
            return httpx.Response(200, json=[])
        return httpx.Response(404)

    store = _FakeUsStore(_universe())
    pipeline = UsMarketPipeline(
        settings=Settings(
            ALPACA_API_KEY="ak",
            ALPACA_API_SECRET="as",
            FINNHUB_API_KEY="fh",
            FINNHUB_MIN_INTERVAL_SECONDS=0.0,
            HTTP_BACKOFF_SECONDS=0.0,
        ),
        store=store,  # type: ignore[arg-type]
        credentials=UsApiCredentials("ak", "as", "fh"),
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        sleep_fn=lambda _: None,
    )
    with pytest.raises(UsSystemicIngestionError, match="finnhub_profile"):
        pipeline.run_daily(
            observed_at=datetime(2026, 3, 15, 22, 0, tzinfo=UTC),
            tickers=[parse_us_ticker("TSM")],
        )
    assert store.fundamentals == []
