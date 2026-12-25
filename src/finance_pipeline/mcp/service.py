from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Literal, Protocol

from finance_pipeline.config import Settings, get_settings
from finance_pipeline.domain import (
    ImpactDirection,
    RevenueQuery,
    RevenueRevision,
    SignalQuery,
    SignalView,
    UsTicker,
    YearMonth,
    parse_tw_code,
    parse_us_ticker,
)
from finance_pipeline.mcp.schemas import (
    CrossMarketSignalItem,
    CrossMarketSignalsResponse,
    CurrencyMap,
    EventReactionSummaryItem,
    FreshnessMeta,
    FundamentalsItem,
    McpErrorPayload,
    PriceHistorySummaryItem,
    PriceSummaryItem,
    ResponseMeta,
    RevenueEventReactionItem,
    RevenueEventReactionsResponse,
    SecFilingItem,
    SignalConsensusItem,
    SignalLinkItem,
    TrackedEquityItem,
    TrackedUniverseResponse,
    TwRevenueItem,
    UsBarItem,
    UsPriceHistoryResponse,
    UsTickerBriefResponse,
)
from finance_pipeline.store import SignalStore
from finance_pipeline.us_domain import (
    TrackedUsEquity,
    UniverseGroup,
    UsDailyBar,
    UsFundamentalsSnapshot,
    UsSecFiling,
    compute_event_reactions,
    compute_signal_consensus,
    compute_trailing_returns,
)
from finance_pipeline.us_store import UsMarketStore

_MAX_BAR_DAYS = 1825
_MAX_LIST_LIMIT = 100
_BRIEF_MIN_BARS_FOR_RETURNS = 65
_ADR_REVENUE_MONTHS_LIMIT = 12


class ReadOnlySignalStore(Protocol):
    def get_revenue(self, query: RevenueQuery) -> list[RevenueRevision]: ...

    def get_signals(self, query: SignalQuery) -> list[SignalView]: ...

    def get_latest_tw_freshness(
        self, *, as_of: datetime | None = None
    ) -> tuple[YearMonth | None, datetime | None]: ...


class ReadOnlyUsStore(Protocol):
    def list_tracked_universe(
        self, *, group: UniverseGroup | None = None
    ) -> tuple[TrackedUsEquity, ...]: ...

    def get_freshness_summary(self) -> dict[UsTicker, tuple[date | None, datetime | None]]: ...

    def get_bars(
        self,
        us_ticker: UsTicker,
        *,
        start_date: date | None = None,
        end_date: date | None = None,
        as_of: datetime | None = None,
        limit: int = 260,
    ) -> list[UsDailyBar]: ...

    def get_latest_fundamentals(
        self, us_ticker: UsTicker, *, as_of: datetime | None = None
    ) -> UsFundamentalsSnapshot | None: ...

    def get_sec_filings(
        self,
        us_ticker: UsTicker,
        *,
        forms: Sequence[str] | None = None,
        as_of: datetime | None = None,
        limit: int = 10,
    ) -> list[UsSecFiling]: ...


def _dec(value: Decimal | None) -> float | None:
    return float(value) if value is not None else None


def _parse_as_of(raw: str | datetime | None) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return raw.astimezone(UTC) if raw.tzinfo is not None else raw.replace(tzinfo=UTC)
    text = raw.strip()
    if not text:
        return None
    if len(text) == 10:
        parsed_date = date.fromisoformat(text)
        return datetime(
            parsed_date.year, parsed_date.month, parsed_date.day, 23, 59, 59, tzinfo=UTC
        )
    normalized = text.replace("Z", "+00:00")
    dt = datetime.fromisoformat(normalized)
    return dt.astimezone(UTC) if dt.tzinfo is not None else dt.replace(tzinfo=UTC)


def _parse_iso_date_arg(raw: str | None, label: str) -> date | None:
    if raw is None:
        return None
    text = raw.strip()
    if not text:
        return None
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"Invalid {label} date '{raw}': expected YYYY-MM-DD") from exc


def _to_bar_item(bar: UsDailyBar) -> UsBarItem:
    return UsBarItem(
        trade_date=bar.trade_date.isoformat(),
        open_usd=float(bar.open_usd),
        high_usd=float(bar.high_usd),
        low_usd=float(bar.low_usd),
        close_usd=float(bar.close_usd),
        volume=bar.volume,
        vwap_usd=_dec(bar.vwap_usd),
        trade_count=bar.trade_count,
        feed=bar.feed,
        adjustment=bar.adjustment,
    )


def _to_fundamentals_item(snap: UsFundamentalsSnapshot | None) -> FundamentalsItem | None:
    if snap is None:
        return None
    return FundamentalsItem(
        observed_at=snap.observed_at.isoformat(),
        currency=snap.currency,
        market_cap_m=_dec(snap.market_cap_m),
        pe_ttm=_dec(snap.pe_ttm),
        eps_ttm=_dec(snap.eps_ttm),
        week52_high=_dec(snap.week52_high),
        week52_low=_dec(snap.week52_low),
        week52_high_date=snap.week52_high_date.isoformat() if snap.week52_high_date else None,
        week52_low_date=snap.week52_low_date.isoformat() if snap.week52_low_date else None,
        revenue_growth_ttm_yoy_pct=_dec(snap.revenue_growth_ttm_yoy_pct),
        gross_margin_ttm_pct=_dec(snap.gross_margin_ttm_pct),
        operating_margin_ttm_pct=_dec(snap.operating_margin_ttm_pct),
        roe_ttm_pct=_dec(snap.roe_ttm_pct),
        beta=_dec(snap.beta),
        dividend_yield_annual_pct=_dec(snap.dividend_yield_annual_pct),
    )


def _to_filing_item(filing: UsSecFiling) -> SecFilingItem:
    return SecFilingItem(
        access_number=str(filing.access_number),
        cik=filing.cik,
        form=filing.form,
        filed_date=filing.filed_date.isoformat(),
        accepted_at=filing.accepted_at.isoformat(),
        report_url=filing.report_url,
        filing_url=filing.filing_url,
    )


def _to_tw_revenue_item(rev: RevenueRevision) -> TwRevenueItem:
    r = rev.revenue
    return TwRevenueItem(
        market=r.market.value,
        company_code=str(r.company_code),
        company_name=r.company_name,
        period_month=r.period_month.to_iso(),
        report_date=r.report_date.isoformat(),
        observed_at=r.observed_at.isoformat(),
        revenue_k=r.revenue_k,
        mom_pct=_dec(r.mom_pct),
        yoy_pct=_dec(r.yoy_pct),
        ytd_revenue_k=r.ytd_revenue_k,
        ytd_yoy_pct=_dec(r.ytd_yoy_pct),
        is_lny_window=rev.is_lny_window,
        revision_no=rev.revision_no,
    )


def _to_signal_item(view: SignalView) -> CrossMarketSignalItem:
    sig = view.signal
    return CrossMarketSignalItem(
        signal_id=view.signal_id,
        source_doc_id=sig.source_doc_id,
        report_type=sig.report_type.value,
        source_ticker=str(sig.source_ticker),
        source_name=sig.source_name,
        title=sig.title,
        as_of_period=sig.as_of_period.to_iso(),
        published_at=sig.published_at.isoformat(),
        english_summary=sig.english_summary,
        tags=list(sig.tags),
        links=[
            SignalLinkItem(
                us_ticker=str(link.us_ticker),
                mapping_type=link.mapping_type.value,
                impact_direction=link.impact_direction.value,
                confidence=link.confidence,
                relationship=link.relationship,
                evidence_quote=link.evidence_quote,
            )
            for link in view.links
        ],
    )


def _to_tracked_equity_item(
    eq: TrackedUsEquity,
    freshness: tuple[date | None, datetime | None] = (None, None),
) -> TrackedEquityItem:
    bar_date, fund_at = freshness
    return TrackedEquityItem(
        us_ticker=str(eq.us_ticker),
        universe_group="tw_adr" if eq.universe_group is UniverseGroup.TW_ADR else "us_supply_chain",
        linked_tw_codes=[str(c) for c in eq.linked_tw_codes],
        linked_tw_count=eq.linked_tw_count,
        adr_tw_code=str(eq.adr_tw_code) if eq.adr_tw_code is not None else None,
        adr_tw_name=eq.adr_tw_name,
        adr_exchange=eq.adr_exchange,
        adr_ratio=eq.adr_ratio,
        latest_bar_date=bar_date.isoformat() if bar_date is not None else None,
        latest_fundamentals_at=fund_at.isoformat() if fund_at is not None else None,
    )


def _build_warnings(
    *,
    bars: Sequence[UsDailyBar] = (),
    fundamentals: UsFundamentalsSnapshot | None = None,
    exclude_lny_distorted: bool = False,
) -> list[str]:
    warnings: list[str] = []
    if any(b.feed == "iex" for b in bars):
        warnings.append("us_bar_volume_is_iex_only")
    if fundamentals is not None and fundamentals.currency != "USD":
        warnings.append("us_fundamentals_non_usd_reporting_currency")
    if exclude_lny_distorted:
        warnings.append("lny_distorted_signals_excluded")
    return warnings


class ReadOnlyMarketService:
    """Transport-agnostic read-only Postgres service backing the 5 MCP tools."""

    def __init__(
        self,
        signal_store: ReadOnlySignalStore,
        us_store: ReadOnlyUsStore,
    ) -> None:
        self._signal_store = signal_store
        self._us_store = us_store

    @classmethod
    def from_settings(cls, settings: Settings | None = None) -> ReadOnlyMarketService:
        resolved = settings or get_settings()
        return cls(
            signal_store=SignalStore.from_settings(resolved, read_only=True),
            us_store=UsMarketStore.from_settings(resolved, read_only=True),
        )

    def _build_meta(
        self,
        *,
        as_of: datetime | None,
        us_latest_bar_date: date | None,
        us_latest_fundamentals_at: datetime | None,
        us_fundamentals_currency: str | None = None,
        warnings: Sequence[str] = (),
    ) -> ResponseMeta:
        tw_period, tw_obs = self._signal_store.get_latest_tw_freshness(as_of=as_of)
        deduped_warnings = list(dict.fromkeys(warnings))
        return ResponseMeta(
            as_of=as_of.isoformat() if as_of is not None else None,
            currencies=CurrencyMap(us_fundamentals=us_fundamentals_currency),
            freshness=FreshnessMeta(
                us_latest_bar_date=us_latest_bar_date.isoformat() if us_latest_bar_date else None,
                us_latest_fundamentals_at=(
                    us_latest_fundamentals_at.isoformat() if us_latest_fundamentals_at else None
                ),
                tw_latest_period=tw_period.to_iso() if tw_period is not None else None,
                tw_latest_observed_at=tw_obs.isoformat() if tw_obs is not None else None,
            ),
            warnings=deduped_warnings,
        )

    def _ticker_not_tracked_error(
        self, raw_ticker: str, tracked_tickers: list[str], *, as_of: datetime | None = None
    ) -> McpErrorPayload:
        return McpErrorPayload(
            error_code="TICKER_NOT_TRACKED",
            message=(
                f"Ticker '{raw_ticker}' is not in the tracked Taiwan-US universe. "
                "Choose one of tracked_universe."
            ),
            tracked_universe=tracked_tickers,
            meta=self._build_meta(
                as_of=as_of, us_latest_bar_date=None, us_latest_fundamentals_at=None
            ),
        )

    def _resolve_tracked_equity(
        self, raw_ticker: str, *, as_of: datetime | None = None
    ) -> tuple[TrackedUsEquity | None, McpErrorPayload | None]:
        universe = self._us_store.list_tracked_universe()
        tracked_tickers = [str(eq.us_ticker) for eq in universe]
        try:
            ticker = parse_us_ticker(raw_ticker)
        except ValueError:
            return None, self._ticker_not_tracked_error(raw_ticker, tracked_tickers, as_of=as_of)
        match = next((eq for eq in universe if eq.us_ticker == ticker), None)
        if match is None:
            return None, self._ticker_not_tracked_error(str(ticker), tracked_tickers, as_of=as_of)
        return match, None

    def _invalid_param(self, message: str) -> McpErrorPayload:
        return McpErrorPayload(
            error_code="INVALID_PARAMETER",
            message=message,
            meta=self._build_meta(
                as_of=None, us_latest_bar_date=None, us_latest_fundamentals_at=None
            ),
        )

    # --- Tool 1: list_tracked_universe ---

    def list_tracked_universe(
        self,
        group: Literal["all", "tw_adr", "us_supply_chain"] = "all",
    ) -> TrackedUniverseResponse | McpErrorPayload:
        if group == "all":
            filter_group = None
        elif group == "tw_adr":
            filter_group = UniverseGroup.TW_ADR
        elif group == "us_supply_chain":
            filter_group = UniverseGroup.US_SUPPLY_CHAIN
        else:
            return self._invalid_param(
                f"Invalid group '{group}': expected 'all', 'tw_adr', or 'us_supply_chain'."
            )

        equities = self._us_store.list_tracked_universe(group=filter_group)
        freshness_map = self._us_store.get_freshness_summary()
        items = [
            _to_tracked_equity_item(eq, freshness_map.get(eq.us_ticker, (None, None)))
            for eq in equities
        ]
        bar_dates = [b for b, _ in freshness_map.values() if b is not None]
        fund_times = [f for _, f in freshness_map.values() if f is not None]
        meta = self._build_meta(
            as_of=None,
            us_latest_bar_date=max(bar_dates) if bar_dates else None,
            us_latest_fundamentals_at=max(fund_times) if fund_times else None,
        )
        return TrackedUniverseResponse(group=group, count=len(items), equities=items, meta=meta)

    # --- Tool 2: get_us_ticker_brief ---

    def get_us_ticker_brief(
        self,
        us_ticker: str,
        *,
        as_of: str | datetime | None = None,
        include_bars: bool = False,
        bar_days: int = 30,
        filings_limit: int = 5,
        signals_limit: int = 6,
        exclude_lny_distorted: bool = True,
    ) -> UsTickerBriefResponse | McpErrorPayload:
        if not (1 <= bar_days <= _MAX_BAR_DAYS):
            return self._invalid_param(f"bar_days must be between 1 and {_MAX_BAR_DAYS}")
        if not (0 <= filings_limit <= _MAX_LIST_LIMIT):
            return self._invalid_param(f"filings_limit must be between 0 and {_MAX_LIST_LIMIT}")
        if not (0 <= signals_limit <= _MAX_LIST_LIMIT):
            return self._invalid_param(f"signals_limit must be between 0 and {_MAX_LIST_LIMIT}")
        try:
            as_of_dt = _parse_as_of(as_of)
        except ValueError as exc:
            return self._invalid_param(f"Invalid as_of timestamp: {exc}")

        equity, err = self._resolve_tracked_equity(us_ticker, as_of=as_of_dt)
        if err is not None or equity is None:
            return err or self._invalid_param("Ticker resolution failed")

        bars_limit = max(_BRIEF_MIN_BARS_FOR_RETURNS, bar_days if include_bars else 0)
        bars = self._us_store.get_bars(equity.us_ticker, as_of=as_of_dt, limit=bars_limit)
        fundamentals = self._us_store.get_latest_fundamentals(equity.us_ticker, as_of=as_of_dt)
        filings = (
            self._us_store.get_sec_filings(equity.us_ticker, as_of=as_of_dt, limit=filings_limit)
            if filings_limit > 0
            else []
        )
        signals = (
            self._signal_store.get_signals(
                SignalQuery(
                    as_of=as_of_dt,
                    us_tickers=(equity.us_ticker,),
                    exclude_lny_distorted=exclude_lny_distorted,
                    limit=signals_limit,
                )
            )
            if signals_limit > 0
            else []
        )
        adr_revs = (
            self._signal_store.get_revenue(
                RevenueQuery(
                    as_of=as_of_dt,
                    company_codes=(equity.adr_tw_code,),
                    limit=_ADR_REVENUE_MONTHS_LIMIT,
                )
            )
            if equity.adr_tw_code is not None
            else []
        )

        week52_high_usd = (
            fundamentals.week52_high
            if fundamentals is not None and fundamentals.currency == "USD"
            else None
        )
        trailing = compute_trailing_returns(
            bars,
            week52_high_usd=week52_high_usd,
        )
        consensus = compute_signal_consensus(signals, equity.us_ticker)

        warnings = _build_warnings(
            bars=bars,
            fundamentals=fundamentals,
            exclude_lny_distorted=exclude_lny_distorted,
        )

        latest_bar_date = bars[-1].trade_date if bars else None
        latest_fund_at = fundamentals.observed_at if fundamentals else None
        equity_item = _to_tracked_equity_item(equity, (latest_bar_date, latest_fund_at))

        return UsTickerBriefResponse(
            equity=equity_item,
            price_summary=PriceSummaryItem(
                latest_trade_date=(
                    trailing.latest_trade_date.isoformat() if trailing.latest_trade_date else None
                ),
                latest_close_usd=_dec(trailing.latest_close_usd),
                ret_1d_pct=_dec(trailing.ret_1d_pct),
                ret_5d_pct=_dec(trailing.ret_5d_pct),
                ret_20d_pct=_dec(trailing.ret_20d_pct),
                ret_60d_pct=_dec(trailing.ret_60d_pct),
                drawdown_from_52w_high_pct=_dec(trailing.drawdown_from_52w_high_pct),
                bar_feed=bars[-1].feed if bars else None,
            ),
            fundamentals=_to_fundamentals_item(fundamentals),
            recent_filings=[_to_filing_item(f) for f in filings],
            adr_tw_revenue=[_to_tw_revenue_item(r) for r in adr_revs],
            recent_signals=[_to_signal_item(s) for s in signals],
            signal_consensus=SignalConsensusItem(
                positive_count=consensus.positive_count,
                negative_count=consensus.negative_count,
                neutral_count=consensus.neutral_count,
                mixed_count=consensus.mixed_count,
                confidence_weighted_score=_dec(consensus.confidence_weighted_score),
                consensus_direction=consensus.consensus_direction.value,
            ),
            bars=[_to_bar_item(b) for b in bars[-bar_days:]] if include_bars else None,
            meta=self._build_meta(
                as_of=as_of_dt,
                us_latest_bar_date=latest_bar_date,
                us_latest_fundamentals_at=latest_fund_at,
                us_fundamentals_currency=fundamentals.currency if fundamentals else None,
                warnings=warnings,
            ),
        )

    # --- Tool 3: get_revenue_event_reactions ---

    def get_revenue_event_reactions(
        self,
        us_ticker: str,
        *,
        as_of: str | datetime | None = None,
        limit: int = 12,
        exclude_lny_distorted: bool = True,
    ) -> RevenueEventReactionsResponse | McpErrorPayload:
        if not (1 <= limit <= _MAX_LIST_LIMIT):
            return self._invalid_param(f"limit must be between 1 and {_MAX_LIST_LIMIT}")
        try:
            as_of_dt = _parse_as_of(as_of)
        except ValueError as exc:
            return self._invalid_param(f"Invalid as_of timestamp: {exc}")

        equity, err = self._resolve_tracked_equity(us_ticker, as_of=as_of_dt)
        if err is not None or equity is None:
            return err or self._invalid_param("Ticker resolution failed")

        signals = self._signal_store.get_signals(
            SignalQuery(
                as_of=as_of_dt,
                us_tickers=(equity.us_ticker,),
                exclude_lny_distorted=exclude_lny_distorted,
                limit=limit,
            )
        )
        start_date: date | None = None
        if signals:
            earliest_pub = min(s.signal.published_at for s in signals)
            start_date = earliest_pub.date() - timedelta(days=14)

        bars = self._us_store.get_bars(
            equity.us_ticker,
            start_date=start_date,
            as_of=as_of_dt,
            limit=_MAX_BAR_DAYS,
        )
        study = compute_event_reactions(equity.us_ticker, signals, bars, as_of=as_of_dt)

        warnings = _build_warnings(bars=bars, exclude_lny_distorted=exclude_lny_distorted)

        return RevenueEventReactionsResponse(
            us_ticker=str(equity.us_ticker),
            universe_group=(
                "tw_adr" if equity.universe_group is UniverseGroup.TW_ADR else "us_supply_chain"
            ),
            events=[
                RevenueEventReactionItem(
                    signal_id=ev.signal_id,
                    source_ticker=str(ev.source_ticker),
                    source_name=ev.source_name,
                    as_of_period=ev.as_of_period,
                    report_type=ev.report_type,
                    published_at=ev.published_at.isoformat(),
                    impact_direction=ev.impact_direction.value,
                    tw_yoy_pct=_dec(ev.tw_yoy_pct),
                    prior_close_date=(
                        ev.prior_close_date.isoformat() if ev.prior_close_date else None
                    ),
                    prior_close_usd=_dec(ev.prior_close_usd),
                    t0_trade_date=ev.t0_trade_date.isoformat() if ev.t0_trade_date else None,
                    ret_t0_pct=_dec(ev.ret_t0_pct),
                    ret_t1_pct=_dec(ev.ret_t1_pct),
                    ret_t5_pct=_dec(ev.ret_t5_pct),
                    ret_t20_pct=_dec(ev.ret_t20_pct),
                )
                for ev in study.events
            ],
            summary=EventReactionSummaryItem(
                event_count=study.summary.event_count,
                avg_ret_t5_on_positive_pct=_dec(study.summary.avg_ret_t5_on_positive_pct),
                avg_ret_t5_on_negative_pct=_dec(study.summary.avg_ret_t5_on_negative_pct),
                hit_rate_t5=_dec(study.summary.hit_rate_t5),
            ),
            meta=self._build_meta(
                as_of=as_of_dt,
                us_latest_bar_date=bars[-1].trade_date if bars else None,
                us_latest_fundamentals_at=None,
                warnings=warnings,
            ),
        )

    # --- Tool 4: get_us_price_history ---

    def get_us_price_history(
        self,
        us_ticker: str,
        *,
        start_date: str | None = None,
        end_date: str | None = None,
        days: int = 60,
        as_of: str | datetime | None = None,
    ) -> UsPriceHistoryResponse | McpErrorPayload:
        if not (1 <= days <= _MAX_BAR_DAYS):
            return self._invalid_param(f"days must be between 1 and {_MAX_BAR_DAYS}")
        try:
            start_d = _parse_iso_date_arg(start_date, "start_date")
            end_d = _parse_iso_date_arg(end_date, "end_date")
            as_of_dt = _parse_as_of(as_of)
        except ValueError as exc:
            return self._invalid_param(str(exc))

        if start_d is not None and end_d is not None and start_d > end_d:
            return self._invalid_param("start_date must be <= end_date")

        equity, err = self._resolve_tracked_equity(us_ticker, as_of=as_of_dt)
        if err is not None or equity is None:
            return err or self._invalid_param("Ticker resolution failed")

        limit = _MAX_BAR_DAYS if start_d is not None else days
        bars = self._us_store.get_bars(
            equity.us_ticker,
            start_date=start_d,
            end_date=end_d,
            as_of=as_of_dt,
            limit=limit,
        )
        period_return_pct: float | None = None
        if len(bars) >= 2 and bars[0].close_usd > 0:
            pct = ((bars[-1].close_usd - bars[0].close_usd) / bars[0].close_usd) * Decimal("100")
            period_return_pct = float(pct.quantize(Decimal("0.0001")))

        warnings = _build_warnings(bars=bars)
        return UsPriceHistoryResponse(
            us_ticker=str(equity.us_ticker),
            bars=[_to_bar_item(b) for b in bars],
            summary=PriceHistorySummaryItem(
                bar_count=len(bars),
                start_date=bars[0].trade_date.isoformat() if bars else None,
                end_date=bars[-1].trade_date.isoformat() if bars else None,
                period_return_pct=period_return_pct,
                period_high_usd=float(max(b.high_usd for b in bars)) if bars else None,
                period_low_usd=float(min(b.low_usd for b in bars)) if bars else None,
            ),
            meta=self._build_meta(
                as_of=as_of_dt,
                us_latest_bar_date=bars[-1].trade_date if bars else None,
                us_latest_fundamentals_at=None,
                warnings=warnings,
            ),
        )

    # --- Tool 5: query_cross_market_signals ---

    def _validate_tracked_us_tickers(
        self, raw_tickers: Sequence[str], *, as_of: datetime | None
    ) -> tuple[tuple[UsTicker, ...] | None, McpErrorPayload | None]:
        if not raw_tickers:
            return (), None
        universe = self._us_store.list_tracked_universe()
        tracked_set = {eq.us_ticker for eq in universe}
        tracked_list = [str(eq.us_ticker) for eq in universe]
        parsed: list[UsTicker] = []
        for raw in raw_tickers:
            try:
                ticker = parse_us_ticker(raw)
            except ValueError:
                return None, self._ticker_not_tracked_error(raw, tracked_list, as_of=as_of)
            if ticker not in tracked_set:
                return None, self._ticker_not_tracked_error(str(ticker), tracked_list, as_of=as_of)
            parsed.append(ticker)
        return tuple(parsed), None

    def query_cross_market_signals(
        self,
        *,
        us_tickers: Sequence[str] | None = None,
        tw_codes: Sequence[str] | None = None,
        as_of: str | datetime | None = None,
        as_of_periods: Sequence[str] | None = None,
        impact_direction: Literal["positive", "negative", "neutral", "mixed"] | None = None,
        exclude_lny_distorted: bool = True,
        min_confidence: float = 0.0,
        limit: int = 20,
    ) -> CrossMarketSignalsResponse | McpErrorPayload:
        if not (1 <= limit <= _MAX_LIST_LIMIT):
            return self._invalid_param(f"limit must be between 1 and {_MAX_LIST_LIMIT}")
        if not (0.0 <= min_confidence <= 1.0):
            return self._invalid_param("min_confidence must be between 0.0 and 1.0")
        try:
            as_of_dt = _parse_as_of(as_of)
            parsed_tw = tuple(parse_tw_code(c) for c in (tw_codes or ()))
            parsed_periods = tuple(YearMonth.from_iso(p) for p in (as_of_periods or ()))
            parsed_dirs = (
                (ImpactDirection(impact_direction),) if impact_direction is not None else ()
            )
        except ValueError as exc:
            return self._invalid_param(str(exc))

        parsed_us, ticker_err = self._validate_tracked_us_tickers(
            us_tickers or (), as_of=as_of_dt
        )
        if ticker_err is not None or parsed_us is None:
            return ticker_err or self._invalid_param("Invalid us_tickers")

        views = self._signal_store.get_signals(
            SignalQuery(
                as_of=as_of_dt,
                us_tickers=parsed_us,
                tw_codes=parsed_tw,
                as_of_periods=parsed_periods,
                impact_directions=parsed_dirs,
                exclude_lny_distorted=exclude_lny_distorted,
                min_confidence=min_confidence,
                limit=limit,
            )
        )
        warnings = _build_warnings(exclude_lny_distorted=exclude_lny_distorted)
        items = [_to_signal_item(v) for v in views]
        return CrossMarketSignalsResponse(
            count=len(items),
            signals=items,
            meta=self._build_meta(
                as_of=as_of_dt,
                us_latest_bar_date=None,
                us_latest_fundamentals_at=None,
                warnings=warnings,
            ),
        )
