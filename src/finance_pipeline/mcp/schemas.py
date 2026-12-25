from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class _McpModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CurrencyMap(_McpModel):
    us_market: Literal["USD"] = "USD"
    us_fundamentals: str | None = None
    tw_revenue: Literal["TWD_thousands"] = "TWD_thousands"


class FreshnessMeta(_McpModel):
    us_latest_bar_date: str | None = None
    us_latest_fundamentals_at: str | None = None
    tw_latest_period: str | None = None
    tw_latest_observed_at: str | None = None


class ResponseMeta(_McpModel):
    as_of: str | None = None
    currencies: CurrencyMap = Field(default_factory=CurrencyMap)
    freshness: FreshnessMeta = Field(default_factory=FreshnessMeta)
    warnings: list[str] = Field(default_factory=list)


class McpErrorPayload(_McpModel):
    ok: Literal[False] = False
    error_code: Literal["TICKER_NOT_TRACKED", "INVALID_PARAMETER"]
    message: str
    tracked_universe: list[str] = Field(default_factory=list)
    meta: ResponseMeta = Field(default_factory=ResponseMeta)


class TrackedEquityItem(_McpModel):
    us_ticker: str
    universe_group: Literal["tw_adr", "us_supply_chain"]
    linked_tw_codes: list[str]
    linked_tw_count: int
    adr_tw_code: str | None = None
    adr_tw_name: str | None = None
    adr_exchange: str | None = None
    adr_ratio: str | None = None
    latest_bar_date: str | None = None
    latest_fundamentals_at: str | None = None


class TrackedUniverseResponse(_McpModel):
    ok: Literal[True] = True
    group: Literal["all", "tw_adr", "us_supply_chain"]
    count: int
    equities: list[TrackedEquityItem]
    meta: ResponseMeta


class UsBarItem(_McpModel):
    trade_date: str
    open_usd: float
    high_usd: float
    low_usd: float
    close_usd: float
    volume: int
    vwap_usd: float | None = None
    trade_count: int | None = None
    feed: Literal["iex", "sip"]
    adjustment: Literal["raw", "split", "dividend", "all"]


class PriceSummaryItem(_McpModel):
    latest_trade_date: str | None = None
    latest_close_usd: float | None = None
    ret_1d_pct: float | None = None
    ret_5d_pct: float | None = None
    ret_20d_pct: float | None = None
    ret_60d_pct: float | None = None
    drawdown_from_52w_high_pct: float | None = None
    bar_feed: Literal["iex", "sip"] | None = None


class FundamentalsItem(_McpModel):
    observed_at: str
    currency: str
    market_cap_m: float | None = None
    pe_ttm: float | None = None
    eps_ttm: float | None = None
    week52_high: float | None = None
    week52_low: float | None = None
    week52_high_date: str | None = None
    week52_low_date: str | None = None
    revenue_growth_ttm_yoy_pct: float | None = None
    gross_margin_ttm_pct: float | None = None
    operating_margin_ttm_pct: float | None = None
    roe_ttm_pct: float | None = None
    beta: float | None = None
    dividend_yield_annual_pct: float | None = None


class SecFilingItem(_McpModel):
    access_number: str
    cik: str
    form: str
    filed_date: str
    accepted_at: str
    report_url: str
    filing_url: str


class TwRevenueItem(_McpModel):
    market: str
    company_code: str
    company_name: str
    period_month: str
    report_date: str
    observed_at: str
    revenue_k: int | None = None
    mom_pct: float | None = None
    yoy_pct: float | None = None
    ytd_revenue_k: int | None = None
    ytd_yoy_pct: float | None = None
    currency: Literal["TWD_thousands"] = "TWD_thousands"
    is_lny_window: bool
    revision_no: int


class SignalLinkItem(_McpModel):
    us_ticker: str
    mapping_type: str
    impact_direction: str
    confidence: float
    relationship: str
    evidence_quote: str


class CrossMarketSignalItem(_McpModel):
    signal_id: int
    source_doc_id: str
    report_type: str
    source_ticker: str
    source_name: str
    title: str
    as_of_period: str
    published_at: str
    english_summary: str
    tags: list[str]
    links: list[SignalLinkItem]


class SignalConsensusItem(_McpModel):
    positive_count: int
    negative_count: int
    neutral_count: int
    mixed_count: int
    confidence_weighted_score: float | None = None
    consensus_direction: str


class UsTickerBriefResponse(_McpModel):
    ok: Literal[True] = True
    equity: TrackedEquityItem
    price_summary: PriceSummaryItem
    fundamentals: FundamentalsItem | None = None
    recent_filings: list[SecFilingItem]
    adr_tw_revenue: list[TwRevenueItem]
    recent_signals: list[CrossMarketSignalItem]
    signal_consensus: SignalConsensusItem
    bars: list[UsBarItem] | None = None
    meta: ResponseMeta


class RevenueEventReactionItem(_McpModel):
    signal_id: int
    source_ticker: str
    source_name: str
    as_of_period: str
    report_type: str
    published_at: str
    impact_direction: str
    tw_yoy_pct: float | None = None
    prior_close_date: str | None = None
    prior_close_usd: float | None = None
    t0_trade_date: str | None = None
    ret_t0_pct: float | None = None
    ret_t1_pct: float | None = None
    ret_t5_pct: float | None = None
    ret_t20_pct: float | None = None


class EventReactionSummaryItem(_McpModel):
    event_count: int
    avg_ret_t5_on_positive_pct: float | None = None
    avg_ret_t5_on_negative_pct: float | None = None
    hit_rate_t5: float | None = None


class RevenueEventReactionsResponse(_McpModel):
    ok: Literal[True] = True
    us_ticker: str
    universe_group: Literal["tw_adr", "us_supply_chain"]
    events: list[RevenueEventReactionItem]
    summary: EventReactionSummaryItem
    meta: ResponseMeta


class PriceHistorySummaryItem(_McpModel):
    bar_count: int
    start_date: str | None = None
    end_date: str | None = None
    period_return_pct: float | None = None
    period_high_usd: float | None = None
    period_low_usd: float | None = None


class UsPriceHistoryResponse(_McpModel):
    ok: Literal[True] = True
    us_ticker: str
    bars: list[UsBarItem]
    summary: PriceHistorySummaryItem
    meta: ResponseMeta


class CrossMarketSignalsResponse(_McpModel):
    ok: Literal[True] = True
    count: int
    signals: list[CrossMarketSignalItem]
    meta: ResponseMeta
