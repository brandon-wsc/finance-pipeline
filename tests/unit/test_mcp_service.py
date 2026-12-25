from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from finance_pipeline.domain import (
    CrossMarketSignal,
    ImpactDirection,
    LinkKind,
    Market,
    MonthlyRevenue,
    ObservedAtPrecision,
    RevenueQuery,
    RevenueRevision,
    Sha256Hex,
    SignalKind,
    SignalQuery,
    SignalUsLink,
    SignalView,
    SourceOrigin,
    UsTicker,
    YearMonth,
    parse_tw_code,
    parse_us_ticker,
)
from finance_pipeline.mcp.schemas import (
    CrossMarketSignalsResponse,
    McpErrorPayload,
    RevenueEventReactionsResponse,
    TrackedUniverseResponse,
    UsPriceHistoryResponse,
    UsTickerBriefResponse,
)
from finance_pipeline.mcp.server import create_mcp_server
from finance_pipeline.mcp.service import ReadOnlyMarketService
from finance_pipeline.store import SignalStore
from finance_pipeline.us_domain import (
    AccessionNumber,
    TrackedUsEquity,
    UniverseGroup,
    UsDailyBar,
    UsFundamentalsSnapshot,
    UsSecFiling,
    effective_us_trade_date,
)

_DUMMY_SHA = Sha256Hex("a" * 64)


class _FakeSignalStore:
    def __init__(
        self,
        revenues: list[RevenueRevision],
        signals: list[SignalView],
    ) -> None:
        self._revenues = revenues
        self._signals = signals
        self.last_signal_query: SignalQuery | None = None

    def get_revenue(self, query: RevenueQuery) -> list[RevenueRevision]:
        out = self._revenues
        if query.company_codes:
            out = [r for r in out if r.revenue.company_code in query.company_codes]
        if query.as_of is not None:
            out = [r for r in out if r.revenue.observed_at <= query.as_of]
        return out[: query.limit]

    @staticmethod
    def _signal_matches_filters(view: SignalView, query: SignalQuery) -> bool:
        if query.as_of is not None and view.signal.published_at > query.as_of:
            return False
        if query.exclude_lny_distorted and "lny_distorted" in view.signal.tags:
            return False
        if query.tw_codes and view.signal.source_ticker not in query.tw_codes:
            return False
        return not (query.as_of_periods and view.signal.as_of_period not in query.as_of_periods)

    def get_signals(self, query: SignalQuery) -> list[SignalView]:
        self.last_signal_query = query
        require_links = bool(query.us_tickers or query.impact_directions or query.min_confidence > 0.0)
        out: list[SignalView] = []
        for view in self._signals:
            if not self._signal_matches_filters(view, query):
                continue
            matched_links = tuple(
                lnk
                for lnk in view.links
                if lnk.confidence >= query.min_confidence
                and (not query.us_tickers or lnk.us_ticker in query.us_tickers)
                and (not query.impact_directions or lnk.impact_direction in query.impact_directions)
            )
            if require_links and not matched_links:
                continue
            out.append(SignalView(signal_id=view.signal_id, signal=view.signal, links=matched_links))
        return out[: query.limit]

    def get_latest_tw_freshness(
        self, *, as_of: datetime | None = None
    ) -> tuple[YearMonth | None, datetime | None]:
        scoped = (
            [r for r in self._revenues if r.revenue.observed_at <= as_of]
            if as_of is not None
            else self._revenues
        )
        if not scoped:
            return None, None
        latest_p = max(r.revenue.period_month for r in scoped)
        latest_obs = max(r.revenue.observed_at for r in scoped)
        return latest_p, latest_obs


class _FakeUsStore:
    def __init__(
        self,
        universe: tuple[TrackedUsEquity, ...],
        bars: dict[UsTicker, list[UsDailyBar]],
        fundamentals: dict[UsTicker, UsFundamentalsSnapshot],
        filings: dict[UsTicker, list[UsSecFiling]],
    ) -> None:
        self._universe = universe
        self._bars = bars
        self._fundamentals = fundamentals
        self._filings = filings

    def list_tracked_universe(
        self, *, group: UniverseGroup | None = None
    ) -> tuple[TrackedUsEquity, ...]:
        if group is None:
            return self._universe
        return tuple(eq for eq in self._universe if eq.universe_group is group)

    def get_freshness_summary(self) -> dict[UsTicker, tuple[date | None, datetime | None]]:
        summary: dict[UsTicker, tuple[date | None, datetime | None]] = {}
        for eq in self._universe:
            eq_bars = self._bars.get(eq.us_ticker, [])
            eq_fund = self._fundamentals.get(eq.us_ticker)
            summary[eq.us_ticker] = (
                eq_bars[-1].trade_date if eq_bars else None,
                eq_fund.observed_at if eq_fund else None,
            )
        return summary

    def get_bars(
        self,
        us_ticker: UsTicker,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        as_of: datetime | None = None,
        limit: int = 260,
    ) -> list[UsDailyBar]:
        bars = list(self._bars.get(us_ticker, []))
        effective_end = end_date
        if as_of is not None:
            pit = effective_us_trade_date(as_of)
            effective_end = min(effective_end, pit) if effective_end is not None else pit
        if start_date is not None:
            bars = [b for b in bars if b.trade_date >= start_date]
        if effective_end is not None:
            bars = [b for b in bars if b.trade_date <= effective_end]
        return bars[-limit:]

    def get_latest_fundamentals(
        self, us_ticker: UsTicker, *, as_of: datetime | None = None
    ) -> UsFundamentalsSnapshot | None:
        snap = self._fundamentals.get(us_ticker)
        if snap is None:
            return None
        if as_of is not None and snap.observed_at > as_of:
            return None
        return snap

    def get_sec_filings(
        self,
        us_ticker: UsTicker,
        *,
        forms: Sequence[str] | None = None,
        as_of: datetime | None = None,
        limit: int = 10,
    ) -> list[UsSecFiling]:
        items = list(self._filings.get(us_ticker, []))
        if forms:
            allowed = {f.upper() for f in forms}
            items = [f for f in items if f.form in allowed]
        if as_of is not None:
            items = [f for f in items if f.accepted_at <= as_of]
        return items[:limit]


def _make_bars(ticker: UsTicker, start: date, closes: Sequence[str]) -> list[UsDailyBar]:
    bars: list[UsDailyBar] = []
    cur = start
    obs = datetime(2026, 3, 25, 22, 0, tzinfo=UTC)
    for raw_c in closes:
        while cur.weekday() >= 5:
            cur += timedelta(days=1)
        close = Decimal(raw_c)
        bars.append(
            UsDailyBar(
                us_ticker=ticker,
                trade_date=cur,
                open_usd=close - Decimal("1.0000"),
                high_usd=close + Decimal("2.0000"),
                low_usd=close - Decimal("2.0000"),
                close_usd=close,
                volume=100_000,
                vwap_usd=close,
                trade_count=500,
                observed_at=obs,
                content_sha256=_DUMMY_SHA,
                feed="iex",
                adjustment="split",
            )
        )
        cur += timedelta(days=1)
    return bars


def _build_fixture_service() -> tuple[ReadOnlyMarketService, _FakeSignalStore]:
    tsm = parse_us_ticker("TSM")
    nvda = parse_us_ticker("NVDA")
    tw_2330 = parse_tw_code("2330")

    universe = (
        TrackedUsEquity(
            us_ticker=tsm,
            universe_group=UniverseGroup.TW_ADR,
            linked_tw_codes=(tw_2330,),
            linked_tw_count=1,
            adr_tw_code=tw_2330,
            adr_tw_name="台積電",
            adr_exchange="NYSE",
            adr_ratio="1 ADR = 5 ordinary shares",
        ),
        TrackedUsEquity(
            us_ticker=nvda,
            universe_group=UniverseGroup.US_SUPPLY_CHAIN,
            linked_tw_codes=(tw_2330,),
            linked_tw_count=1,
        ),
    )

    tsm_bars = _make_bars(
        tsm,
        date(2026, 3, 2),
        ["180.0000", "182.0000", "185.0000", "186.0000", "190.0000", "195.0000", "200.0000", "204.0000", "208.0000", "210.0000"],
    )
    nvda_bars = _make_bars(
        nvda,
        date(2026, 3, 2),
        ["120.0000", "121.0000", "122.0000", "123.0000", "125.0000", "126.0000", "130.0000", "132.0000", "135.0000", "138.0000"],
    )

    fundamentals = {
        tsm: UsFundamentalsSnapshot(
            us_ticker=tsm,
            observed_at=datetime(2026, 3, 14, 22, 0, tzinfo=UTC),
            market_cap_m=Decimal("53550332.0000"),
            pe_ttm=Decimal("24.5000"),
            eps_ttm=Decimal("98.2500"),
            week52_high=Decimal("2590.0000"),
            week52_low=Decimal("1430.0000"),
            week52_high_date=date(2026, 2, 18),
            week52_low_date=date(2025, 8, 5),
            revenue_growth_ttm_yoy_pct=Decimal("32.5000"),
            gross_margin_ttm_pct=Decimal("56.1000"),
            operating_margin_ttm_pct=Decimal("45.0000"),
            roe_ttm_pct=Decimal("28.4000"),
            beta=Decimal("1.1500"),
            dividend_yield_annual_pct=Decimal("1.4500"),
            content_sha256=_DUMMY_SHA,
            currency="TWD",
        ),
        nvda: UsFundamentalsSnapshot(
            us_ticker=nvda,
            observed_at=datetime(2026, 3, 14, 22, 0, tzinfo=UTC),
            market_cap_m=Decimal("3379440.0000"),
            pe_ttm=Decimal("42.0000"),
            eps_ttm=Decimal("3.2000"),
            week52_high=Decimal("150.0000"),
            week52_low=Decimal("90.0000"),
            week52_high_date=date(2026, 2, 18),
            week52_low_date=date(2025, 8, 5),
            revenue_growth_ttm_yoy_pct=Decimal("60.0000"),
            gross_margin_ttm_pct=Decimal("74.0000"),
            operating_margin_ttm_pct=Decimal("62.0000"),
            roe_ttm_pct=Decimal("90.0000"),
            beta=Decimal("1.6500"),
            dividend_yield_annual_pct=Decimal("0.0300"),
            content_sha256=_DUMMY_SHA,
            currency="USD",
        ),
    }

    filings = {
        tsm: [
            UsSecFiling(
                us_ticker=tsm,
                access_number=AccessionNumber("0001046179-26-000041"),
                cik="0001046179",
                form="6-K",
                filed_date=date(2026, 3, 10),
                accepted_at=datetime(2026, 3, 10, 12, 0, tzinfo=UTC),
                report_url="https://sec.gov/6k",
                filing_url="https://sec.gov/6k-index",
                observed_at=datetime(2026, 3, 10, 22, 0, tzinfo=UTC),
            )
        ]
    }

    revenues = [
        RevenueRevision(
            id=1,
            snapshot_id=1,
            revenue=MonthlyRevenue(
                market=Market.TWSE,
                company_code=tw_2330,
                company_name="台積電",
                industry="半導體業",
                period_month=YearMonth(2026, 2),
                report_date=date(2026, 3, 10),
                source_origin=SourceOrigin.LIVE_OPENAPI,
                observed_at_precision=ObservedAtPrecision.EXACT,
                observed_at=datetime(2026, 3, 10, 5, 30, tzinfo=UTC),
                revenue_k=260_000_000,
                prior_month_revenue_k=280_000_000,
                prior_year_revenue_k=180_000_000,
                mom_pct=Decimal("-7.14"),
                yoy_pct=Decimal("44.44"),
                ytd_revenue_k=540_000_000,
                prior_year_ytd_revenue_k=390_000_000,
                ytd_yoy_pct=Decimal("38.46"),
                remarks=None,
                content_sha256=_DUMMY_SHA,
            ),
            superseded_at=None,
            is_current=True,
            revision_no=1,
            prior_revision_revenue_k=None,
        )
    ]

    sig_lny_combined = SignalView(
        signal_id=101,
        signal=CrossMarketSignal(
            source_doc_id="twse:2330:2026-02:lny_combined",
            revenue_row_id=1,
            report_type=SignalKind.LNY_COMBINED_JAN_FEB,
            source_ticker=tw_2330,
            source_name="台積電",
            title="TSMC Jan-Feb 2026 combined revenue +38.46% YoY",
            source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
            published_at=datetime(2026, 3, 4, 21, 30, tzinfo=UTC),
            as_of_period=YearMonth(2026, 2),
            english_summary="Combined Jan-Feb revenue rose 38.46% YoY.",
            tags=("twse", "lny_combined"),
            payload={"ytd_yoy_pct": "38.46"},
        ),
        links=(
            SignalUsLink(
                us_ticker=tsm,
                mapping_type=LinkKind.ADR_1TO1,
                confidence=1.0,
                impact_direction=ImpactDirection.POSITIVE,
                relationship="Primary Taiwan ADR",
                evidence_quote="YTD YoY +38.46%",
            ),
            SignalUsLink(
                us_ticker=nvda,
                mapping_type=LinkKind.SUPPLIER,
                confidence=0.9,
                impact_direction=ImpactDirection.POSITIVE,
                relationship="Foundry supplier for AI GPUs",
                evidence_quote="YTD YoY +38.46%",
            ),
        ),
    )

    sig_lny_distorted = SignalView(
        signal_id=102,
        signal=CrossMarketSignal(
            source_doc_id="twse:2330:2026-01:monthly",
            revenue_row_id=1,
            report_type=SignalKind.MONTHLY_REVENUE,
            source_ticker=tw_2330,
            source_name="台積電",
            title="TSMC Jan 2026 revenue (LNY distorted)",
            source_url="https://openapi.twse.com.tw/v1/opendata/t187ap05_L",
            published_at=datetime(2026, 2, 10, 5, 30, tzinfo=UTC),
            as_of_period=YearMonth(2026, 1),
            english_summary="Standalone January revenue distorted by LNY timing.",
            tags=("twse", "lny_distorted"),
            payload={"yoy_pct": "25.00"},
        ),
        links=(
            SignalUsLink(
                us_ticker=tsm,
                mapping_type=LinkKind.ADR_1TO1,
                confidence=1.0,
                impact_direction=ImpactDirection.NEUTRAL,
                relationship="Primary Taiwan ADR",
                evidence_quote="LNY neutral",
            ),
        ),
    )

    signal_store = _FakeSignalStore(revenues, [sig_lny_combined, sig_lny_distorted])
    us_store = _FakeUsStore(universe, {tsm: tsm_bars, nvda: nvda_bars}, fundamentals, filings)
    return ReadOnlyMarketService(signal_store, us_store), signal_store


def test_list_tracked_universe_groups_and_freshness() -> None:
    service, _ = _build_fixture_service()

    all_res = service.list_tracked_universe(group="all")
    assert isinstance(all_res, TrackedUniverseResponse)
    assert all_res.ok is True
    assert all_res.count == 2
    assert all_res.meta.currencies.us_market == "USD"
    assert all_res.meta.currencies.tw_revenue == "TWD_thousands"
    assert all_res.meta.freshness.tw_latest_period == "2026-02"
    assert all_res.meta.freshness.us_latest_bar_date == "2026-03-13"

    adr_res = service.list_tracked_universe(group="tw_adr")
    assert isinstance(adr_res, TrackedUniverseResponse)
    assert [e.us_ticker for e in adr_res.equities] == ["TSM"]


def test_get_us_ticker_brief_adr_vs_supply_chain_and_untracked_error() -> None:
    service, _ = _build_fixture_service()

    tsm_brief = service.get_us_ticker_brief("TSM", as_of="2026-03-15", include_bars=False)
    assert isinstance(tsm_brief, UsTickerBriefResponse)
    assert tsm_brief.equity.universe_group == "tw_adr"
    assert tsm_brief.bars is None
    assert tsm_brief.price_summary.latest_close_usd == 210.0
    assert tsm_brief.fundamentals is not None and tsm_brief.fundamentals.pe_ttm == 24.5
    assert tsm_brief.fundamentals.currency == "TWD"
    assert tsm_brief.meta.currencies.us_fundamentals == "TWD"
    # Non-USD 52-week high must never be compared against USD bar close
    assert tsm_brief.price_summary.drawdown_from_52w_high_pct is None
    assert "us_fundamentals_non_usd_reporting_currency" in tsm_brief.meta.warnings
    assert len(tsm_brief.recent_filings) == 1
    assert len(tsm_brief.adr_tw_revenue) == 1
    assert tsm_brief.adr_tw_revenue[0].currency == "TWD_thousands"
    assert tsm_brief.signal_consensus.positive_count == 1
    assert tsm_brief.meta.as_of == "2026-03-15T23:59:59+00:00"
    assert "us_bar_volume_is_iex_only" in tsm_brief.meta.warnings
    assert "lny_distorted_signals_excluded" in tsm_brief.meta.warnings

    tsm_with_bars = service.get_us_ticker_brief("TSM", include_bars=True, bar_days=3)
    assert isinstance(tsm_with_bars, UsTickerBriefResponse)
    assert tsm_with_bars.bars is not None and len(tsm_with_bars.bars) == 3

    nvda_brief = service.get_us_ticker_brief("NVDA")
    assert isinstance(nvda_brief, UsTickerBriefResponse)
    assert nvda_brief.equity.universe_group == "us_supply_chain"
    assert nvda_brief.adr_tw_revenue == []
    assert nvda_brief.meta.currencies.us_fundamentals == "USD"
    assert "us_fundamentals_non_usd_reporting_currency" not in nvda_brief.meta.warnings
    assert nvda_brief.price_summary.drawdown_from_52w_high_pct == -8.0

    err = service.get_us_ticker_brief("TSLA")
    assert isinstance(err, McpErrorPayload)
    assert err.ok is False
    assert err.error_code == "TICKER_NOT_TRACKED"
    assert err.tracked_universe == ["TSM", "NVDA"]


def test_get_revenue_event_reactions_computes_returns_and_respects_as_of() -> None:
    service, _ = _build_fixture_service()

    res = service.get_revenue_event_reactions("NVDA", as_of="2026-03-15", limit=5)
    assert isinstance(res, RevenueEventReactionsResponse)
    assert res.summary.event_count == 1
    ev = res.events[0]
    assert ev.prior_close_date == "2026-03-04"
    assert ev.t0_trade_date == "2026-03-05"
    assert ev.ret_t5_pct is not None and ev.ret_t5_pct > 0
    assert res.summary.hit_rate_t5 == 1.0


def test_get_us_price_history_and_validation() -> None:
    service, _ = _build_fixture_service()

    hist = service.get_us_price_history("TSM", days=5, as_of="2026-03-15")
    assert isinstance(hist, UsPriceHistoryResponse)
    assert hist.summary.bar_count == 5
    assert hist.summary.start_date == "2026-03-09"
    assert hist.summary.end_date == "2026-03-13"
    assert hist.summary.period_return_pct is not None and hist.summary.period_return_pct > 0

    bad = service.get_us_price_history("TSM", start_date="2026-03-15", end_date="2026-03-01")
    assert isinstance(bad, McpErrorPayload)
    assert bad.error_code == "INVALID_PARAMETER"


def test_query_cross_market_signals_filters_direction_and_lny() -> None:
    service, fake_store = _build_fixture_service()

    pos = service.query_cross_market_signals(
        us_tickers=["NVDA"],
        impact_direction="positive",
        exclude_lny_distorted=True,
    )
    assert isinstance(pos, CrossMarketSignalsResponse)
    assert pos.count == 1
    assert pos.signals[0].links[0].us_ticker == "NVDA"
    assert fake_store.last_signal_query is not None
    assert fake_store.last_signal_query.impact_directions == (ImpactDirection.POSITIVE,)

    neg = service.query_cross_market_signals(us_tickers=["NVDA"], impact_direction="negative")
    assert isinstance(neg, CrossMarketSignalsResponse)
    assert neg.count == 0

    all_tsm = service.query_cross_market_signals(
        us_tickers=["TSM"],
        exclude_lny_distorted=False,
    )
    assert isinstance(all_tsm, CrossMarketSignalsResponse)
    assert all_tsm.count == 2

    untracked = service.query_cross_market_signals(us_tickers=["TSLA"])
    assert isinstance(untracked, McpErrorPayload)
    assert untracked.error_code == "TICKER_NOT_TRACKED"
    assert untracked.tracked_universe == ["TSM", "NVDA"]

    # Freshness respects as_of cutoff (no post-as_of look-ahead leakage)
    early = service.get_us_ticker_brief("TSM", as_of="2026-03-01")
    assert isinstance(early, UsTickerBriefResponse)
    assert early.meta.freshness.tw_latest_period is None


def test_signal_store_read_only_blocks_writes() -> None:
    ro = SignalStore("postgresql://unused:unused@localhost:5432/unused", read_only=True)
    with pytest.raises(PermissionError):
        ro.ensure_schema()
    with pytest.raises(PermissionError):
        ro.sync_entity_links([])
    with pytest.raises(PermissionError):
        ro.relink_signals()


def test_create_mcp_server_registers_five_tools() -> None:
    import asyncio

    service, _ = _build_fixture_service()
    server = create_mcp_server(service)
    tools = asyncio.run(server.list_tools())
    tool_names = {t.name for t in tools}
    assert tool_names == {
        "list_tracked_universe",
        "get_us_ticker_brief",
        "get_revenue_event_reactions",
        "get_us_price_history",
        "query_cross_market_signals",
    }
